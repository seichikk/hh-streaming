import argparse
import json
import re
import signal
import subprocess
import sys
import time

from confluent_kafka import ConsumerGroupState, ConsumerGroupTopicPartitions, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from pipeline import config, logs, messages
from pipeline.monitor import describe, iceberg_rows, parse

TOPIC_CONFIG = {"retention.ms": "-1", "cleanup.policy": "delete"}


class Service:
    def __init__(self, name, module, args, out):
        self.name = name
        self.file = (out / f"{name}.log").open("a", encoding="utf-8")
        self.proc = subprocess.Popen(
            [sys.executable, "-u", "-m", module, *args], cwd=config.ROOT, stdout=self.file, stderr=subprocess.STDOUT
        )
        self.started_at = messages.now()

    def stop(self, sig=signal.SIGTERM, timeout=180):
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
            self.proc.wait(timeout)
        self.file.close()


def committed(admin, group, topic):
    request = ConsumerGroupTopicPartitions(group, [TopicPartition(topic, 0)])
    [tp] = admin.list_consumer_group_offsets([request])[group].result().topic_partitions
    return max(tp.offset, 0)


def ready(admin, group):
    description = admin.describe_consumer_groups([group])[group].result()
    return description.state == ConsumerGroupState.STABLE and bool(description.members)


def end(admin, topic):
    tp = TopicPartition(topic, 0)
    return admin.list_offsets({tp: OffsetSpec.latest()})[tp].result().offset


def wait(condition, timeout, what, alive=()):
    deadline = time.monotonic() + timeout
    while not condition():
        for service in alive:
            if service.proc.poll() is not None:
                raise RuntimeError(f"{service.name} завершился с кодом {service.proc.returncode}, причина в {service.name}.log")
        if time.monotonic() > deadline:
            raise TimeoutError(f"не дождался: {what}")
        time.sleep(0.2)


def reset(admin, log):
    listed = {g.group_id for g in admin.list_consumer_groups(request_timeout=30).result().valid}
    groups = [g for g in (config.DECISION_GROUP, config.SINK_GROUP) if g in listed]
    for group, future in (admin.delete_consumer_groups(groups, request_timeout=30) if groups else {}).items():
        future.result()
        log.info(f"группа {group} удалена")
    existing = admin.list_topics(timeout=30).topics
    old = [t for t in (config.VACANCIES, config.ANSWERS) if t in existing]
    for topic, future in (admin.delete_topics(old, operation_timeout=60) if old else {}).items():
        future.result()
        log.info(f"топик {topic} удалён")
    deadline = time.monotonic() + 120
    for topic in (config.VACANCIES, config.ANSWERS):
        while True:
            try:
                admin.create_topics([NewTopic(topic, 1, 1, config=TOPIC_CONFIG)], operation_timeout=60)[topic].result()
                break
            except KafkaException as error:
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS or time.monotonic() > deadline:
                    raise
                time.sleep(1)
        log.info(f"топик {topic} создан заново: 1 партиция, retention.ms=-1")
    catalog = config.catalog()
    if catalog.table_exists(config.TABLE):
        catalog.purge_table(config.TABLE)
        log.info(f"таблица {'.'.join(config.TABLE)} прошлого прогона удалена вместе со своими файлами")


def first_match(path, pattern):
    found = re.search(pattern, path.read_text(encoding="utf-8"))
    return int(found.group(1)) if found else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--backend", choices=("model", "regex"), default="model")
    parser.add_argument("--kill-at", type=int, default=75)
    parser.add_argument("--pause", type=float, default=120.0)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--timeout", type=float, default=3600.0)
    args, extra = parser.parse_known_args()
    out = config.LOGS / args.name
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"журналы прогона {args.name} уже лежат в {out}, выберите другое имя")
    log = logs.setup("run", out / "run.log")
    total = sum(1 for _ in config.BATCH.open(encoding="utf-8"))
    admin = AdminClient(config.KAFKA)
    if args.reset:
        reset(admin, log)
    if any(end(admin, t) for t in (config.VACANCIES, config.ANSWERS)) or iceberg_rows():
        raise SystemExit("в топиках или в таблице остались данные прошлого прогона, запустите с --reset")

    decision_args = ["--backend", args.backend, *extra]
    events = {
        "name": args.name,
        "backend": args.backend,
        "decision_args": decision_args,
        "vacancies": total,
        "kill_at": args.kill_at,
        "pause_s": args.pause,
        "producer_interval_s": args.interval,
        "started_at": messages.now(),
    }

    def snapshot(label):
        moment, output = messages.now(), describe()
        (out / f"groups_{label}.txt").write_text(f"# {moment}\n{output}\n", encoding="utf-8")
        row = parse(output).get(config.DECISION_GROUP, {})
        log.info(f"снимок kafka-consumer-groups.sh в groups_{label}.txt: {config.DECISION_GROUP} CURRENT-OFFSET {row.get('CURRENT-OFFSET')}, LOG-END-OFFSET {row.get('LOG-END-OFFSET')}, LAG {row.get('LAG')}, CONSUMER-ID {row.get('CONSUMER-ID')}")
        return moment

    services = []
    try:
        monitor = Service("monitor", "pipeline.monitor", ["--out", str(out)], out)
        sink = Service("sink", "pipeline.sink", [], out)
        decision = Service("decision_run1", "pipeline.decision_service", decision_args, out)
        services += [monitor, sink, decision]
        log.info(f"запущены монитор, приёмник и сервис модели ({' '.join(decision_args)})")
        wait(lambda: ready(admin, config.SINK_GROUP) and ready(admin, config.DECISION_GROUP), 600, "потребители в группах", services)
        producer = Service("producer", "pipeline.producer", ["--interval", str(args.interval)], out)
        services.append(producer)
        events["producer_started_at"] = producer.started_at
        log.info(f"обе группы стабильны, отправитель запущен: {total} вакансий с интервалом {args.interval:g} с")

        wait(lambda: committed(admin, config.DECISION_GROUP, config.VACANCIES) >= args.kill_at, args.timeout, f"{args.kill_at} обработанных вакансий", [monitor, sink, decision])
        decision.stop(signal.SIGKILL)
        killed = time.monotonic()
        events["killed_at"] = messages.now()
        events["offset_at_kill"] = committed(admin, config.DECISION_GROUP, config.VACANCIES)
        log.info(f"сервис модели убит через SIGKILL (kill -9), offset группы {config.DECISION_GROUP} в момент остановки {events['offset_at_kill']}")
        snapshot("after_kill")

        wait(lambda: time.monotonic() - killed >= args.pause, args.pause + 60, "конец паузы", [monitor, sink])
        events["offset_before_restart"] = committed(admin, config.DECISION_GROUP, config.VACANCIES)
        snapshot("before_restart")
        decision = Service("decision_run2", "pipeline.decision_service", decision_args, out)
        services.append(decision)
        events["restarted_at"] = decision.started_at
        log.info(f"пауза {args.pause:g} с прошла, сервис модели запущен снова; offset группы перед запуском {events['offset_before_restart']}")
        wait(lambda: ready(admin, config.DECISION_GROUP), 600, "сервис модели снова в группе", [monitor, sink, decision])
        snapshot("after_restart")

        wait(
            lambda: committed(admin, config.DECISION_GROUP, config.VACANCIES) >= total and iceberg_rows() >= total,
            args.timeout, "все ответы в iceberg", [monitor, sink, decision],
        )
        events["processed_at"] = messages.now()
        log.info(f"все {total} вакансий обработаны и лежат в iceberg, жду два замера монитора с нулевым лагом")
        if producer.proc.wait(60) != 0:
            raise RuntimeError("отправитель завершился с ошибкой, см. producer.log")
        time.sleep(25)
        snapshot("final")
    finally:
        for service in reversed(services):
            service.stop()
        events["finished_at"] = messages.now()
        if (out / "decision_run2.log").exists():
            events["resume_offset_logged"] = first_match(out / "decision_run2.log", r"с сохранённого offset (\d+)")
            events["first_offset_after_restart"] = first_match(out / "decision_run2.log", r"offset (\d+): вакансия")
        (out / "events.json").write_text(json.dumps(events, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        log.info("все сервисы остановлены, события прогона в events.json")


if __name__ == "__main__":
    main()

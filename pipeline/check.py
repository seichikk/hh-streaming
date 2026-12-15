import argparse
import csv
import json
import statistics
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from pipeline import config, logs, messages


def read_topic(topic, isolation):
    consumer = Consumer({
        **config.KAFKA,
        "group.id": "pipeline-check",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "isolation.level": isolation,
    })
    low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)
    consumer.assign([TopicPartition(topic, 0, low)])
    found = []
    try:
        while True:
            msg = consumer.poll(10)
            if msg is None:
                raise TimeoutError(f"топик {topic} не дочитан до конца")
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    break
                raise KafkaException(msg.error())
            found.append(msg)
    finally:
        consumer.close()
    return found, high


def seconds(start, finish):
    return (messages.parse(finish) - messages.parse(start)).total_seconds()


def rate(times):
    return round((len(times) - 1) / seconds(times[0], times[-1]) * 60, 2) if len(times) > 1 else None


def percentile(values, q):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(q * (len(ordered) - 1)))]


def lag_at(lag, moment, column):
    before = [r for r in lag if r["time"] <= moment and r[column] != ""]
    return int(before[-1][column]) if before else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--export", type=Path, default=config.ANSWERS_FILE)
    args = parser.parse_args()
    args.export = config.ROOT / args.export
    run = config.LOGS / args.name
    out = config.RESULTS / args.name
    out.mkdir(parents=True, exist_ok=True)
    log = logs.setup("check", run / "check.log")
    with config.BATCH.open(encoding="utf-8") as f:
        batch = [json.loads(line) for line in f]
    sent = {b["vacancy_id"]: b for b in batch}

    tbl = config.catalog().load_table(config.TABLE)
    rows = tbl.scan().to_arrow().to_pylist()
    ids = Counter(r["vacancy_id"] for r in rows)
    duplicates = sorted(i for i, c in ids.items() if c > 1)
    missing = sorted(set(sent) - set(ids))
    extra = sorted(set(ids) - set(sent))
    snapshots = tbl.metadata.snapshots
    log.info(
        f"iceberg {'.'.join(config.TABLE)}: {len(rows)} строк, уникальных vacancy_id {len(ids)}, повторов {len(duplicates)}, "
        f"потеряно {len(missing)}, лишних {len(extra)}; отправлено {len(sent)}; снапшотов {len(snapshots)}, текущий {tbl.current_snapshot().snapshot_id}"
    )

    vacancies, vacancies_end = read_topic(config.VACANCIES, "read_committed")
    answers, answers_end = read_topic(config.ANSWERS, "read_committed")
    raw, _ = read_topic(config.ANSWERS, "read_uncommitted")
    sent_at = {}
    for msg in vacancies:
        vacancy = messages.decode("vacancy", msg.value())
        sent_at.setdefault(vacancy["vacancy_id"], vacancy["sent_at"])
    in_topic = {}
    for msg in answers:
        answer = messages.decode("answer", msg.value())
        in_topic.setdefault(answer["vacancy_id"], []).append(answer)
    committed_offsets = {msg.offset() for msg in answers}
    aborted = [messages.decode("answer", msg.value()) | {"offset": msg.offset()} for msg in raw if msg.offset() not in committed_offsets]
    markers = answers_end - len(raw)
    topic_duplicates = sorted(i for i, found in in_topic.items() if len(found) > 1)
    same = sum(1 for r in rows if in_topic.get(r["vacancy_id"]) == [r])
    log.info(f"топик {config.VACANCIES}: {len(vacancies)} сообщений, уникальных vacancy_id {len(sent_at)}, конец лога {vacancies_end}")
    log.info(
        f"топик {config.ANSWERS}: {len(answers)} подтверждённых ответов, уникальных vacancy_id {len(in_topic)}, повторов {len(topic_duplicates)}; "
        f"сообщений в отменённых транзакциях: {len(aborted)} {[a['vacancy_id'] for a in aborted]}; служебных записей транзакций: {markers}, конец лога {answers_end}"
    )
    log.info(f"строк iceberg, совпавших с сообщением в топике answers поле в поле: {same} из {len(rows)}")

    ordered = sorted(rows, key=lambda r: r["answered_at"])
    same_order = [r["vacancy_id"] for r in ordered] == [b["vacancy_id"] for b in batch]
    fields = messages.fields("answer")
    args.export.parent.mkdir(parents=True, exist_ok=True)
    with args.export.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(ordered)
    log.info(f"таблица выгружена в {args.export.relative_to(config.ROOT)}: {len(ordered)} строк, колонки {', '.join(fields)}; порядок совпадает с порядком отправки: {same_order}")

    events = json.loads((run / "events.json").read_text(encoding="utf-8"))
    with (run / "lag.csv").open(encoding="utf-8") as f:
        lag = list(csv.DictReader(f))
    times = [r["answered_at"] for r in ordered]
    first_run = [t for t in times if t < events["killed_at"]]
    second_run = [t for t in times if t > events["restarted_at"]]
    working = seconds(first_run[0], first_run[-1]) + seconds(second_run[0], second_run[-1])
    inference = [r["inference_ms"] for r in rows]
    latency = [seconds(sent_at[r["vacancy_id"]], r["answered_at"]) for r in rows if r["vacancy_id"] in sent_at]
    decision_lag = [int(r["decision_lag"]) for r in lag if r["decision_lag"]]
    sink_lag = [int(r["sink_lag"]) for r in lag if r["sink_lag"]]
    gap = [int(r["kafka_minus_iceberg"]) for r in lag if r["kafka_minus_iceberg"]]
    metrics = {
        "vacancies_per_minute": {
            "first_run": rate(first_run),
            "second_run": rate(second_run),
            "both_runs_without_pause": round((len(first_run) + len(second_run) - 2) / working * 60, 2),
            "whole_stream_with_pause": round(len(times) / seconds(events["producer_started_at"], times[-1]) * 60, 2),
            "model_only": round(60000 / statistics.mean(inference), 2),
        },
        "answers": {"first_run": len(first_run), "second_run": len(second_run)},
        "inference_ms": {"mean": round(statistics.mean(inference)), "median": statistics.median(inference), "p90": percentile(inference, 0.9), "max": max(inference)},
        "sent_to_answer_s": {"median": round(statistics.median(latency), 1), "p90": round(percentile(latency, 0.9), 1), "max": round(max(latency), 1)},
        "stream_minutes": round(seconds(events["producer_started_at"], times[-1]) / 60, 2),
        "decision_lag": {
            "max": max(decision_lag),
            "at_kill": lag_at(lag, events["killed_at"], "decision_lag"),
            "before_restart": lag_at(lag, events["restarted_at"], "decision_lag"),
            "final": decision_lag[-1],
            "samples": len(decision_lag),
        },
        "sink_lag": {"max": max(sink_lag), "final": sink_lag[-1]},
        "kafka_minus_iceberg": {"max": max(gap), "final": gap[-1]},
    }
    checks = {
        "sent": len(sent),
        "iceberg_rows": len(rows),
        "iceberg_unique_ids": len(ids),
        "duplicates": duplicates,
        "missing": missing,
        "extra": extra,
        "snapshots": len(snapshots),
        "current_snapshot": tbl.current_snapshot().snapshot_id,
        "vacancies_messages": len(vacancies),
        "answers_committed": len(answers),
        "answers_duplicates": topic_duplicates,
        "answers_aborted": aborted,
        "transaction_markers": markers,
        "answers_log_end": answers_end,
        "rows_equal_to_topic": same,
        "export": str(args.export.relative_to(config.ROOT)),
        "export_order_is_send_order": same_order,
        "resume_offset_logged": events.get("resume_offset_logged"),
        "offset_at_kill": events.get("offset_at_kill"),
        "first_offset_after_restart": events.get("first_offset_after_restart"),
        "grades": dict(Counter(r["grade"] for r in rows).most_common()),
        "formats": dict(Counter(r["work_format"] for r in rows).most_common()),
        "format_vs_schedule": {f"{s} → {w}": c for (s, w), c in sorted(Counter((sent[r["vacancy_id"]]["schedule"], r["work_format"]) for r in rows).items())},
        "grade_vs_experience": {f"{e} → {g}": c for (e, g), c in sorted(Counter((sent[r["vacancy_id"]]["experience"], r["grade"]) for r in rows).items())},
    }
    (out / "metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (out / "check.json").write_text(json.dumps(checks, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    speed = metrics["vacancies_per_minute"]
    log.info(
        f"скорость, вакансий в минуту: первый запуск {speed['first_run']}, второй {speed['second_run']}, оба без паузы {speed['both_runs_without_pause']}, "
        f"весь поток с паузой {speed['whole_stream_with_pause']}; среднее время модели на вакансию {metrics['inference_ms']['mean']} мс"
    )
    log.info(
        f"лаг {config.DECISION_GROUP}: максимум {metrics['decision_lag']['max']}, в момент остановки {metrics['decision_lag']['at_kill']}, "
        f"перед перезапуском {metrics['decision_lag']['before_restart']}, в конце {metrics['decision_lag']['final']}; "
        f"лаг {config.SINK_GROUP} в конце {metrics['sink_lag']['final']}; kafka минус iceberg: максимум {metrics['kafka_minus_iceberg']['max']}, в конце {metrics['kafka_minus_iceberg']['final']}"
    )
    log.info(
        f"перезапуск: offset при остановке {events.get('offset_at_kill')}, после запуска сервис прочитал сохранённый offset "
        f"{events.get('resume_offset_logged')} и первым обработал offset {events.get('first_offset_after_restart')}"
    )
    ok = not duplicates and not missing and not extra and len(rows) == len(sent) >= config.BATCH_SIZE and not topic_duplicates
    log.info("потерь и повторов нет" if ok else "есть расхождения, подробности в check.json")
    log.info(f"итоги в {out.relative_to(config.ROOT)}/metrics.json и check.json")


if __name__ == "__main__":
    main()

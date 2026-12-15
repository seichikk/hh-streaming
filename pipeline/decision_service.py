import argparse
import time

from confluent_kafka import Consumer, KafkaException, Producer

from pipeline import config, logs, messages
from pipeline.decision import Model, Regex


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", choices=("model", "regex"), default="model")
    parser.add_argument("--grade-mode", choices=("whole", "chunks"), default="whole")
    parser.add_argument("--format-mode", choices=("whole", "chunks"), default="chunks")
    parser.add_argument("--chunk-size", type=int, default=1500)
    args = parser.parse_args()
    log = logs.setup("decision")
    stop = logs.Stop()

    if args.backend == "model":
        decider = Model(grade_mode=args.grade_mode, format_mode=args.format_mode, chunk_size=args.chunk_size)
        log.info(f"модель {decider.model_name()} по {config.MODEL_URL}/v1/systemone: грейд по {args.grade_mode}, формат по {args.format_mode}, части до {args.chunk_size} символов")
    else:
        decider = Regex()
        log.info("сервис на регулярных выражениях, пауза 1–2 с на вакансию")

    consumer = Consumer({
        **config.KAFKA,
        "group.id": config.DECISION_GROUP,
        "client.id": "decision-service",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "max.poll.interval.ms": 600000,
    })
    producer = Producer({
        **config.KAFKA,
        "client.id": "decision-service",
        "transactional.id": "decision-service",
        "acks": "all",
    })
    producer.init_transactions(60)
    log.info("транзакционный продюсер готов, незавершённые транзакции прошлого запуска отменены")

    def on_assign(client, partitions):
        for p in client.committed(partitions, timeout=30):
            where = f"с сохранённого offset {p.offset}" if p.offset >= 0 else "с начала топика: сохранённого offset нет"
            log.info(f"группа {config.DECISION_GROUP} получила {p.topic}[{p.partition}], читаю {where}")

    consumer.subscribe([config.VACANCIES], on_assign=on_assign)
    done = 0
    try:
        while not stop.requested:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            vacancy = messages.decode("vacancy", msg.value())
            started = time.perf_counter()
            result = decider.decide(vacancy["name"], vacancy["description"])
            elapsed = round((time.perf_counter() - started) * 1000)
            answer = {
                "vacancy_id": vacancy["vacancy_id"],
                "grade": result["grade"],
                "work_format": result["work_format"],
                "model": decider.model_name(),
                "answered_at": messages.now(),
                "grade_probability": result["grade_probability"],
                "work_format_probability": result["work_format_probability"],
                "chunks": result["chunks"],
                "inference_ms": elapsed,
            }
            producer.begin_transaction()
            try:
                producer.produce(config.ANSWERS, key=str(answer["vacancy_id"]).encode(), value=messages.encode("answer", answer))
                producer.send_offsets_to_transaction(consumer.position(consumer.assignment()), consumer.consumer_group_metadata(), 60)
                producer.commit_transaction(60)
            except Exception:
                producer.abort_transaction(60)
                raise
            done += 1
            probability = lambda p: "" if p is None else f" ({p:.2f})"
            log.info(
                f"offset {msg.offset()}: вакансия {answer['vacancy_id']} → грейд {answer['grade']}{probability(answer['grade_probability'])}, "
                f"формат {answer['work_format']}{probability(answer['work_format_probability'])}, частей {answer['chunks']}, {elapsed} мс; "
                f"ответ и offset {msg.offset() + 1} зафиксированы одной транзакцией, за этот запуск {done}"
            )
    finally:
        consumer.close()
        log.info(f"остановлен, обработано за этот запуск: {done}")


if __name__ == "__main__":
    main()

import argparse
import json
import time

from confluent_kafka import KafkaException, Producer

from pipeline import config, logs, messages


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=float, default=0.0)
    args = parser.parse_args()
    log = logs.setup("producer")
    with config.BATCH.open(encoding="utf-8") as f:
        batch = [json.loads(line) for line in f]
    producer = Producer({
        **config.KAFKA,
        "client.id": "vacancy-producer",
        "enable.idempotence": True,
        "acks": "all",
    })
    log.info(f"отправляю {len(batch)} вакансий из {config.BATCH.relative_to(config.ROOT)} в топик {config.VACANCIES} по одной")
    for number, vacancy in enumerate(batch, 1):
        message = {
            "vacancy_id": vacancy["vacancy_id"],
            "name": vacancy["name"],
            "description": vacancy["description"],
            "sent_at": messages.now(),
        }
        report = {}
        producer.produce(
            config.VACANCIES,
            key=str(vacancy["vacancy_id"]).encode(),
            value=messages.encode("vacancy", message),
            on_delivery=lambda err, msg: report.update(error=err, offset=msg.offset()),
        )
        producer.flush(30)
        if report.get("error") is not None or "offset" not in report:
            raise KafkaException(report.get("error"))
        log.info(f"вакансия {number}/{len(batch)} {vacancy['vacancy_id']} записана в {config.VACANCIES}[0] с offset {report['offset']}")
        if args.interval:
            time.sleep(args.interval)
    log.info(f"готово, отправлено вакансий: {len(batch)}")


if __name__ == "__main__":
    main()

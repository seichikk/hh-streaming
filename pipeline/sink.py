import argparse
import time

import pyarrow as pa
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, TopicPartition
from pyiceberg.exceptions import NoSuchTableError

from pipeline import config, logs, messages

SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
    pa.field("grade_probability", pa.float64()),
    pa.field("work_format_probability", pa.float64()),
    pa.field("chunks", pa.int32(), nullable=False),
    pa.field("inference_ms", pa.int64(), nullable=False),
])
OFFSET_KEY = "kafka.{topic}.{partition}.next-offset"


def table():
    catalog = config.catalog()
    try:
        return catalog.load_table(config.TABLE)
    except NoSuchTableError:
        pass
    if SCHEMA.names != messages.fields("answer"):
        raise ValueError("колонки таблицы не совпадают с полями сообщения answer")
    catalog.create_namespace_if_not_exists(config.NAMESPACE)
    return catalog.create_table(config.TABLE, schema=SCHEMA, location=f"file://{config.TABLE_LOCATION}")


def stored_offsets(tbl):
    snapshot = tbl.current_snapshot()
    if snapshot is None:
        return {}
    prefix = OFFSET_KEY.format(topic=config.ANSWERS, partition="")
    return {
        int(key.removeprefix(prefix).split(".")[0]): int(value)
        for key, value in snapshot.summary.additional_properties.items()
        if key.startswith(prefix)
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, default=10)
    parser.add_argument("--seconds", type=float, default=10.0)
    args = parser.parse_args()
    log = logs.setup("sink")
    stop = logs.Stop()
    tbl = table()
    log.info(f"таблица {'.'.join(config.TABLE)} в каталоге {config.CATALOG_NAME} ({config.CATALOG_DB}), данные в {config.TABLE_LOCATION}")
    log.info(f"дописываю пачками до {args.batch} ответов или раз в {args.seconds:g} с")

    consumer = Consumer({
        **config.KAFKA,
        "group.id": config.SINK_GROUP,
        "client.id": "iceberg-sink",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    committed = {}

    def on_assign(client, partitions):
        in_table = stored_offsets(tbl)
        assigned = client.committed(partitions, timeout=30)
        for p in assigned:
            group = p.offset if p.offset >= 0 else None
            saved = in_table.get(p.partition)
            start = max((o for o in (group, saved) if o is not None), default=None)
            p.offset = OFFSET_BEGINNING if start is None else start
            committed[p.partition] = group
            log.info(
                f"группа {config.SINK_GROUP} получила {p.topic}[{p.partition}]: offset группы {group}, "
                f"offset в последнем снапшоте iceberg {saved}, читаю {'с начала топика' if start is None else f'с offset {start}'}"
            )
        client.assign(assigned)

    def positions():
        return {p.partition: p.offset for p in consumer.position(consumer.assignment()) if p.offset >= 0}

    def commit(offsets):
        consumer.commit(offsets=[TopicPartition(config.ANSWERS, p, o) for p, o in offsets.items()], asynchronous=False)
        committed.update(offsets)

    consumer.subscribe([config.ANSWERS], on_assign=on_assign)
    rows, offsets, first, written = [], [], None, 0

    def flush():
        nonlocal rows, offsets, first, written
        nxt = positions()
        properties = {OFFSET_KEY.format(topic=config.ANSWERS, partition=p): str(o) for p, o in nxt.items()}
        tbl.append(pa.Table.from_pylist(rows, schema=SCHEMA), snapshot_properties=properties)
        commit(nxt)
        written += len(rows)
        snapshot = tbl.current_snapshot()
        log.info(
            f"в iceberg дописано ответов: {len(rows)}, offset {offsets[0]}–{offsets[-1]}, снапшот {snapshot.snapshot_id}, "
            f"строк в таблице {snapshot.summary['total-records']}; offset группы {', '.join(map(str, nxt.values()))}"
        )
        rows, offsets, first = [], [], None

    try:
        while not stop.requested:
            for msg in consumer.consume(num_messages=100, timeout=1.0):
                if msg.error():
                    raise KafkaException(msg.error())
                rows.append(messages.decode("answer", msg.value()))
                offsets.append(msg.offset())
                first = first or time.monotonic()
            if rows and (len(rows) >= args.batch or time.monotonic() - first >= args.seconds):
                flush()
            elif not rows and committed:
                ahead = {p: o for p, o in positions().items() if committed.get(p) is None or o > committed[p]}
                if ahead:
                    commit(ahead)
                    log.info(f"новых ответов нет, offset группы сдвинут до {', '.join(map(str, ahead.values()))} за служебные записи транзакций")
        if rows:
            flush()
    finally:
        consumer.close()
        log.info(f"остановлен, за этот запуск записано в iceberg ответов: {written}")


if __name__ == "__main__":
    main()

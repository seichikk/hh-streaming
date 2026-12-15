import argparse
import csv
import subprocess
import time
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

from pipeline import config, logs, messages

COMMAND = (
    "docker", "exec", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
    "--bootstrap-server", "localhost:9092", "--describe", "--all-groups",
)
COLUMNS = (
    "time", "decision_offset", "vacancies_end", "decision_lag", "decision_consumers",
    "sink_offset", "answers_end", "sink_lag", "sink_consumers", "iceberg_rows", "kafka_minus_iceberg",
)


def describe():
    result = subprocess.run(COMMAND, capture_output=True, text=True, timeout=120)
    return (result.stdout + result.stderr).strip()


def parse(output):
    found, header = {}, None
    for line in output.splitlines():
        parts = line.split()
        if parts[:2] == ["GROUP", "TOPIC"]:
            header = parts
        elif header and len(parts) == len(header):
            row = dict(zip(header, parts))
            found[row["GROUP"]] = row
    return found


def number(value):
    return None if value in (None, "-") else int(value)


def active(row):
    return int(row.get("CONSUMER-ID", "-") != "-") if row else None


def iceberg_rows():
    try:
        snapshot = config.catalog().load_table(config.TABLE).current_snapshot()
    except NoSuchTableError:
        return 0
    return 0 if snapshot is None else int(snapshot.summary["total-records"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--every", type=float, default=10.0)
    parser.add_argument("--out", type=Path, default=config.LOGS)
    args = parser.parse_args()
    log = logs.setup("monitor")
    stop = logs.Stop()
    args.out.mkdir(parents=True, exist_ok=True)
    table = args.out / "lag.csv"
    fresh = not table.exists()
    log.info(f"раз в {args.every:g} с вызываю kafka-consumer-groups.sh --describe --all-groups, сырой вывод в consumer_groups.log, разбор в lag.csv")
    with (args.out / "consumer_groups.log").open("a", encoding="utf-8") as raw, table.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if fresh:
            writer.writerow(COLUMNS)
        while not stop.requested:
            started = time.monotonic()
            moment = messages.now()
            output = describe()
            rows = iceberg_rows()
            raw.write(f"=== {moment}\n{output}\n\n")
            raw.flush()
            groups = parse(output)
            d, s = groups.get(config.DECISION_GROUP, {}), groups.get(config.SINK_GROUP, {})
            sent = number(d.get("LOG-END-OFFSET"))
            record = [
                moment, number(d.get("CURRENT-OFFSET")), sent, number(d.get("LAG")), active(d),
                number(s.get("CURRENT-OFFSET")), number(s.get("LOG-END-OFFSET")), number(s.get("LAG")), active(s),
                rows, None if sent is None else sent - rows,
            ]
            writer.writerow(record)
            f.flush()
            log.info(
                f"{config.DECISION_GROUP}: offset {record[1]} из {record[2]}, LAG {record[3]}, активных потребителей {record[4]}; "
                f"{config.SINK_GROUP}: offset {record[5]} из {record[6]}, LAG {record[7]}; строк в iceberg {rows}, в kafka вакансий {sent}"
            )
            while not stop.requested and time.monotonic() - started < args.every:
                time.sleep(0.2)
    log.info("остановлен")


if __name__ == "__main__":
    main()

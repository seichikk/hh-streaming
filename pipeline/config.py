import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LAKEHOUSE = Path(os.environ.get("LAKEHOUSE_DIR", Path.home() / "lakehouse"))
CATALOG_NAME = "lake"
CATALOG_DB = LAKEHOUSE / "warehouse" / "catalog.db"
NAMESPACE = "stream"
TABLE = (NAMESPACE, "vacancy_answers")
TABLE_LOCATION = LAKEHOUSE / "warehouse" / NAMESPACE / "vacancy_answers"
BATCH = ROOT / "data" / "batch.jsonl"
SCHEMAS = ROOT / "schemas"
LOGS = ROOT / "logs"
RESULTS = ROOT / "results"
ANSWERS_FILE = ROOT / "answers.csv"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA = {"bootstrap.servers": BOOTSTRAP, "broker.address.family": "v4"}
VACANCIES = "vacancies"
ANSWERS = "answers"
DECISION_GROUP = "decision-service"
SINK_GROUP = "iceberg-sink"
MODEL_URL = os.environ.get("MODEL_URL", "http://127.0.0.1:8000")
BATCH_SIZE = 150


def catalog():
    from pyiceberg.catalog.sql import SqlCatalog

    return SqlCatalog(CATALOG_NAME, uri=f"sqlite:///{CATALOG_DB}", warehouse=(LAKEHOUSE / "warehouse").as_uri())

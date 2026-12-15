import json
from datetime import datetime, timezone
from functools import cache

from jsonschema import Draft202012Validator

from pipeline import config


@cache
def schema(name):
    value = json.loads((config.SCHEMAS / f"{name}.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(value)
    return value


@cache
def validator(name):
    return Draft202012Validator(schema(name))


def fields(name):
    return list(schema(name)["properties"])


def encode(name, message):
    validator(name).validate(message)
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


def decode(name, raw):
    message = json.loads(raw.decode("utf-8"))
    validator(name).validate(message)
    return message


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def parse(value):
    return datetime.fromisoformat(value)

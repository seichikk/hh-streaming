import math
import random
import re
import time

import httpx

from pipeline import config

GRADES = ("junior", "middle", "senior", "lead")
FORMATS = ("офис", "гибрид", "удалённо", "не указано")

GRADE_QUESTION = {
    "type": "choice",
    "instructions": "Какой грейд специалиста нужен по этой вакансии?",
    "criteria": {
        "junior": "junior: начинающий разработчик, опыт до 1–2 лет, работает под присмотром старших коллег",
        "middle": "middle: самостоятельный разработчик, опыт примерно от 2 до 5 лет",
        "senior": "senior: опытный разработчик, больше 5 лет опыта, сложные задачи, архитектура, наставничество",
        "lead": "lead: руководит командой разработки или техническим направлением (тимлид, техлид)",
    },
}

FORMAT_QUESTION = {
    "type": "choice",
    "instructions": "В каком формате предлагается работа по этой вакансии?",
    "criteria": {
        "офис": "офис: работа только в офисе компании",
        "гибрид": "гибрид: часть дней в офисе, часть дней удалённо",
        "удалённо": "удалённо: полностью удалённая работа, можно работать из дома или из другого города",
        "не указано": "не указано: в тексте нет сведений о формате работы",
    },
}


def split(text, size):
    if len(text) <= size:
        return [text]
    limit = max(1, size // 4)
    pieces = []
    for piece in re.split(r"(?<=[.!?;])\s+|\n+", text):
        piece = piece.strip()
        while len(piece) > limit:
            cut = piece.rfind(" ", 0, limit)
            cut = cut if cut > 0 else limit
            pieces.append(piece[:cut].strip())
            piece = piece[cut:].strip()
        if piece:
            pieces.append(piece)

    def pack(capacity):
        parts, current = [], ""
        for piece in pieces:
            if current and len(current) + 1 + len(piece) > capacity:
                parts.append(current)
                current = piece
            else:
                current = f"{current} {piece}".strip()
        return parts + [current] if current else parts

    count = math.ceil(len(text) / size)
    while len(pack(size)) > count:
        count += 1
    low, high = limit, size
    while low < high:
        middle = (low + high) // 2
        if len(pack(middle)) <= count:
            high = middle
        else:
            low = middle + 1
    return pack(low)


def state(name, text, part=None, total=None):
    head = f"Вакансия: {name}"
    if part is not None and total > 1:
        head += f"\nЧасть описания {part} из {total}"
    return f"{head}\n\n{text}"


def merge_format(answers):
    for group in (("гибрид", "удалённо"), ("офис",), ("не указано",)):
        hits = [a for a in answers if a["choice"] in group]
        if hits:
            best = max(hits, key=lambda a: a["probabilities"][a["choice"]])
            return best["choice"], best["probabilities"][best["choice"]]
    raise ValueError("пустой список ответов")


def merge_grade(answers):
    weights = [a.get("confidence", 0.0) for a in answers]
    if sum(weights) <= 0:
        weights = [1.0] * len(answers)
    total = sum(weights)
    mean = {g: sum(w * a["probabilities"][g] for w, a in zip(weights, answers)) / total for g in GRADES}
    grade = max(GRADES, key=lambda g: (mean[g], -GRADES.index(g)))
    return grade, mean[grade]


class Model:
    def __init__(self, url=config.MODEL_URL, grade_mode="whole", format_mode="chunks", chunk_size=1500, timeout=300):
        self.http = httpx.Client(base_url=url, timeout=timeout)
        self.grade_mode = grade_mode
        self.format_mode = format_mode
        self.chunk_size = chunk_size
        self.name = None

    def ask(self, text, questions):
        for attempt in range(4):
            try:
                response = self.http.post("/v1/systemone", json={"state": text, "questions": questions})
                response.raise_for_status()
                body = response.json()
                self.name = body["model"]
                return body["answers"]
            except (httpx.TransportError, httpx.HTTPStatusError):
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt)

    def decide(self, name, description):
        parts = split(description, self.chunk_size)
        whole, chunked = {}, {}
        if self.grade_mode == "whole":
            whole["grade"] = GRADE_QUESTION
        if self.format_mode == "whole":
            whole["work_format"] = FORMAT_QUESTION
        if self.grade_mode == "chunks":
            chunked["grade"] = GRADE_QUESTION
        if self.format_mode == "chunks":
            chunked["work_format"] = FORMAT_QUESTION
        if len(parts) == 1:
            whole, chunked = whole | chunked, {}
        answers = self.ask(state(name, description), whole) if whole else {}
        per_part = [self.ask(state(name, part, i, len(parts)), chunked) for i, part in enumerate(parts, 1)] if chunked else []
        if "grade" in answers:
            grade, grade_p = answers["grade"]["choice"], answers["grade"]["probabilities"][answers["grade"]["choice"]]
        else:
            grade, grade_p = merge_grade([a["grade"] for a in per_part])
        if "work_format" in answers:
            fmt = answers["work_format"]["choice"]
            fmt_p = answers["work_format"]["probabilities"][fmt]
        else:
            fmt, fmt_p = merge_format([a["work_format"] for a in per_part])
        return {
            "grade": grade,
            "grade_probability": round(grade_p, 4),
            "work_format": fmt,
            "work_format_probability": round(fmt_p, 4),
            "chunks": len(parts) if per_part else 1,
        }

    def model_name(self):
        if self.name is None:
            self.ask("Вакансия: проверка", {"work_format": FORMAT_QUESTION})
        return self.name


GRADE_PATTERNS = (
    ("lead", r"\b(team ?lead|tech ?lead|lead|тимлид\w*|техлид\w*|руковод\w* (группы|команды|разработки|направления))\b"),
    ("senior", r"\b(senior|сеньор\w*|синьор\w*|старш\w* (программист|разработчик)\w*|ведущ\w* (программист|разработчик)\w*)"),
    ("middle", r"\b(middle|мидл\w*|миддл\w*)\b"),
    ("junior", r"\b(junior|джун\w*|джуниор\w*|младш\w* (программист|разработчик)\w*|стаж[её]р\w*|intern|internship|начинающ\w*)\b"),
)

GRADE_NOISE = re.compile(
    r"(рост\w*|вырасти|расти|развити\w*|развиться|дорасти|карьер\w*)[^.;]{0,30} до (уровня |позиции |грейда )?\w+"
    r"|(интервью|собеседовани\w*|встреч\w*|созвон\w*|общени\w*|онбординг\w*|работ\w*|наставничеств\w*) с (\w+ ){0,2}"
    r"(senior|lead|сеньор|тимлид|техлид|team ?lead|tech ?lead)\w*"
    r"|ведущ\w* (\w+ ){0,2}(разработчик|производител|поставщик|интегратор)\w* (\w+ )?"
    r"(сапр|по|программн\w*|решени\w*|систем\w*|продукт\w*|платформ\w*|оборудовани\w*|в област\w*)\b"
    r"|команд\w*[^.;]{0,30}\d+ человек[^.;]{0,150}"
)

FORMAT_PATTERNS = (
    ("гибрид", r"гибрид\w*|hybrid|частичн\w* удал[её]нн?\w*|комбинированн\w* (формат|график|вариант|режим)\w*"),
    ("удалённо", r"удал[её]нн\w*|удал[её]нк\w*|remote|дистанционн\w*|из дома|из любой точки"),
    ("офис", r"офис\w*|office|on-?site"),
)

FORMAT_NOISE = re.compile(
    r"(бэк|фронт|мидл)[- ]?офис\w*"
    r"|офисн\w* (платформ|пакет|приложени|программ|техник)\w*"
    r"|(ms|microsoft) ?office\w*"
    r"|домашн\w* офис\w*"
    r"|удал[её]нн\w* (отладк|доступ|сервер|репозитори|подключени)\w*"
    r"|без (возможности )?удал[её]н\w*( работ\w*| формат\w*| режим\w*)?"
    r"|удал[её]нн\w* (работа|формат|режим)\w*( работы)? не (предусмотрен|поддержива|рассматрива|возможн)\w*"
)


class Regex:
    name = "regex"

    def __init__(self, pause=(1.0, 2.0)):
        self.pause = pause

    def decide(self, name, description):
        time.sleep(random.uniform(*self.pause))
        grade = "unknown"
        for text in (name.lower(), GRADE_NOISE.sub(" ", description.lower())):
            found = [g for g, pattern in GRADE_PATTERNS if re.search(pattern, text)]
            if found:
                grade = found[0]
                break
        text = FORMAT_NOISE.sub(" ", f"{name}\n{description}".lower())
        fmt = next((f for f, pattern in FORMAT_PATTERNS if re.search(pattern, text)), "не указано")
        return {"grade": grade, "grade_probability": None, "work_format": fmt, "work_format_probability": None, "chunks": 1}

    def model_name(self):
        return self.name

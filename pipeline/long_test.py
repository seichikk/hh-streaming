import argparse
import csv
import json
import statistics
import time

from pipeline import config, logs
from pipeline.decision import FORMAT_QUESTION, GRADE_QUESTION, Model, merge_format, merge_grade, split, state

LABELS = config.ROOT / "data" / "long_labels.json"


def timed(call):
    started = time.perf_counter()
    result = call()
    return result, round((time.perf_counter() - started) * 1000)


def picked(answer):
    return answer["choice"], answer["probabilities"][answer["choice"]]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--top", type=int, default=20)
    parser.add_argument("--chunk-size", type=int, default=1500)
    args = parser.parse_args()
    name = f"long_test_{args.chunk_size}"
    log = logs.setup("long_test", config.LOGS / f"{name}.log")
    with config.BATCH.open(encoding="utf-8") as f:
        batch = [json.loads(line) for line in f]
    longest = sorted(batch, key=lambda b: (len(b["description"]), b["vacancy_id"]), reverse=True)[: args.top]
    labels = json.loads(LABELS.read_text(encoding="utf-8"))
    model = Model(chunk_size=args.chunk_size)
    model.ask(state("прогрев", "Работа в офисе."), {"work_format": FORMAT_QUESTION})
    log.info(
        f"модель {model.name}: {len(longest)} самых длинных вакансий, от {len(longest[-1]['description'])} до "
        f"{len(longest[0]['description'])} символов, части до {args.chunk_size} символов"
    )

    rows = []
    for v in longest:
        text = v["description"]
        parts = split(text, args.chunk_size)

        def ask_parts(question, key):
            return [model.ask(state(v["name"], p, i, len(parts)), {key: question})[key] for i, p in enumerate(parts, 1)]

        whole, whole_ms = timed(lambda: model.ask(state(v["name"], text), {"work_format": FORMAT_QUESTION})["work_format"])
        pieces, chunks_ms = timed(lambda: ask_parts(FORMAT_QUESTION, "work_format"))
        grade_whole, grade_whole_ms = timed(lambda: model.ask(state(v["name"], text), {"grade": GRADE_QUESTION})["grade"])
        grade_pieces, grade_chunks_ms = timed(lambda: ask_parts(GRADE_QUESTION, "grade"))
        fmt_whole, fmt_whole_p = picked(whole)
        fmt_chunks, fmt_chunks_p = merge_format(pieces)
        grade_w, grade_w_p = picked(grade_whole)
        grade_c, grade_c_p = merge_grade(grade_pieces)
        label = labels[str(v["vacancy_id"])]
        row = {
            "vacancy_id": v["vacancy_id"],
            "name": v["name"],
            "length": len(text),
            "chunks": len(parts),
            "label": label["work_format"],
            "acceptable": "|".join(label["acceptable"]),
            "label_position": round(label["evidence_at"] / len(text), 2),
            "format_whole": fmt_whole,
            "format_whole_p": round(fmt_whole_p, 4),
            "format_chunks": fmt_chunks,
            "format_chunks_p": round(fmt_chunks_p, 4),
            "format_per_chunk": " | ".join(f"{a['choice']} {a['probabilities'][a['choice']]:.2f}" for a in pieces),
            "format_changed": fmt_whole != fmt_chunks,
            "whole_ok": fmt_whole in label["acceptable"],
            "chunks_ok": fmt_chunks in label["acceptable"],
            "format_whole_ms": whole_ms,
            "format_chunks_ms": chunks_ms,
            "grade_whole": grade_w,
            "grade_whole_p": round(grade_w_p, 4),
            "grade_chunks": grade_c,
            "grade_chunks_p": round(grade_c_p, 4),
            "grade_per_chunk": " | ".join(f"{a['choice']} {a['probabilities'][a['choice']]:.2f}/{a['confidence']:.2f}" for a in grade_pieces),
            "grade_changed": grade_w != grade_c,
            "grade_whole_ms": grade_whole_ms,
            "grade_chunks_ms": grade_chunks_ms,
            "experience": v["experience"],
            "schedule": v["schedule"],
        }
        rows.append(row)
        log.info(
            f"{v['vacancy_id']}, длина {len(text)}, частей {len(parts)}: формат целиком {fmt_whole} ({fmt_whole_p:.2f}), "
            f"по частям {fmt_chunks} ({fmt_chunks_p:.2f}) [{row['format_per_chunk']}], эталон {label['work_format']}; "
            f"{whole_ms} мс против {chunks_ms} мс; грейд целиком {grade_w} ({grade_w_p:.2f}), по частям {grade_c} ({grade_c_p:.2f})"
        )

    whole_total = sum(r["format_whole_ms"] for r in rows)
    chunks_total = sum(r["format_chunks_ms"] for r in rows)
    summary = {
        "model": model.name,
        "vacancies": len(rows),
        "chunk_size": args.chunk_size,
        "chunks_per_vacancy": {"mean": round(statistics.mean(r["chunks"] for r in rows), 2), "min": min(r["chunks"] for r in rows), "max": max(r["chunks"] for r in rows)},
        "format_changed": sum(r["format_changed"] for r in rows),
        "format_correct_whole": sum(r["whole_ok"] for r in rows),
        "format_correct_chunks": sum(r["chunks_ok"] for r in rows),
        "format_exact_whole": sum(r["format_whole"] == r["label"] for r in rows),
        "format_exact_chunks": sum(r["format_chunks"] == r["label"] for r in rows),
        "format_whole_ms_total": whole_total,
        "format_chunks_ms_total": chunks_total,
        "format_time_ratio": round(chunks_total / whole_total, 2),
        "format_time_ratio_median": round(statistics.median(r["format_chunks_ms"] / r["format_whole_ms"] for r in rows), 2),
        "grade_changed": sum(r["grade_changed"] for r in rows),
        "grade_time_ratio": round(sum(r["grade_chunks_ms"] for r in rows) / sum(r["grade_whole_ms"] for r in rows), 2),
        "whole_answers": {f: sum(r["format_whole"] == f for r in rows) for f in FORMAT_QUESTION["criteria"]},
        "chunks_answers": {f: sum(r["format_chunks"] == f for r in rows) for f in FORMAT_QUESTION["criteria"]},
    }
    config.RESULTS.mkdir(parents=True, exist_ok=True)
    with (config.RESULTS / f"{name}.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    (config.RESULTS / f"{name}.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log.info(
        f"формат изменился в {summary['format_changed']} из {len(rows)} вакансий; верно по эталону: целиком {summary['format_correct_whole']}, "
        f"по частям {summary['format_correct_chunks']}; время по частям больше в {summary['format_time_ratio']} раза "
        f"(медиана по вакансиям {summary['format_time_ratio_median']}); грейд изменился в {summary['grade_changed']}"
    )
    log.info(f"подробности в results/{name}.csv и results/{name}.json")


if __name__ == "__main__":
    main()

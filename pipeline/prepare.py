import json

from pyiceberg.expressions import In

from pipeline import config, logs


def main():
    log = logs.setup("prepare")
    catalog = config.catalog()
    silver = catalog.load_table("silver.vacancies")
    rows = silver.scan(selected_fields=("vacancy_id", "published_at", "name", "experience", "schedule")).to_arrow().to_pylist()
    log.info(f"в silver.vacancies {len(rows)} вакансий варианта, снапшот {silver.current_snapshot().snapshot_id}")

    ids = {str(r["vacancy_id"]) for r in rows}
    bronze = catalog.load_table("bronze.vacancies").scan(
        row_filter=In("vacancy_id", ids), selected_fields=("vacancy_id", "description")
    ).to_arrow()
    descriptions = dict(zip((int(i) for i in bronze["vacancy_id"].to_pylist()), bronze["description"].to_pylist()))
    log.info(f"описания {len(descriptions)} вакансий взяты из bronze.vacancies по vacancy_id: в silver колонки description нет")

    ordered = sorted(rows, key=lambda r: (r["published_at"], r["vacancy_id"]), reverse=True)
    seen, unique, skipped = set(), [], 0
    for row in ordered:
        text = descriptions[row["vacancy_id"]]
        if text in seen:
            skipped += 1 if len(unique) < config.BATCH_SIZE else 0
            continue
        seen.add(text)
        unique.append(row | {"description": text})
    batch = unique[: config.BATCH_SIZE]
    log.info(f"уникальных описаний {len(unique)} из {len(ordered)}, до набора первых {config.BATCH_SIZE} пропущено повторов: {skipped}")

    config.BATCH.parent.mkdir(parents=True, exist_ok=True)
    with config.BATCH.open("w", encoding="utf-8") as f:
        for row in batch:
            f.write(json.dumps({
                "vacancy_id": row["vacancy_id"],
                "published_at": row["published_at"].isoformat(),
                "name": row["name"],
                "description": row["description"],
                "experience": row["experience"],
                "schedule": row["schedule"],
            }, ensure_ascii=False) + "\n")
    lengths = sorted(len(r["description"]) for r in batch)
    log.info(
        f"в {config.BATCH.relative_to(config.ROOT)} записано {len(batch)} вакансий, опубликованы с {batch[-1]['published_at']} "
        f"по {batch[0]['published_at']}, vacancy_id от {batch[0]['vacancy_id']} вниз, длина описания от {lengths[0]} до {lengths[-1]} символов"
    )


if __name__ == "__main__":
    main()

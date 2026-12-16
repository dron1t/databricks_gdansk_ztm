from datetime import UTC, datetime, timedelta


def prune(raw, days, sample, dry):
    if days < 1:
        raise ValueError("Keep at least one full day")
    cutoff = (datetime.now(UTC) - timedelta(days=days)).date().isoformat()
    for folder in raw.glob("endpoint=*/ingest_date=*"):
        if folder.name.split("=")[1] >= cutoff:
            continue
        seen = set()
        for path in sorted(folder.rglob("*")):
            if path.suffix not in (".gz", ".zip"):
                continue
            if sample and path.parent.name.startswith("ingest_hour=") and path.parent not in seen:
                seen.add(path.parent)
                continue
            print(path)
            if not dry:
                path.unlink()

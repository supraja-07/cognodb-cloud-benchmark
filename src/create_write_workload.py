from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QUERY_IDS = ROOT / "data" / "benchmark" / "query_ids.txt"
OUTPUT = ROOT / "data" / "benchmark" / "write_workload.txt"


def main() -> None:
    if not QUERY_IDS.exists():
        raise SystemExit(f"Query ID file not found: {QUERY_IDS}")

    source_ids = [line.strip() for line in QUERY_IDS.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not source_ids:
        raise SystemExit("Query ID file contains no IDs.")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        f"{source_id}\tbenchmark-write-{index:04d}\n"
        for index, source_id in enumerate(source_ids, start=1)
    ]
    OUTPUT.write_text("".join(rows), encoding="utf-8")
    print(f"Created {OUTPUT.relative_to(ROOT)} with {len(rows)} write pairs.")


if __name__ == "__main__":
    main()
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "processed" / "pokec_500k.txt"
OUTPUT = ROOT / "data" / "benchmark" / "pokec_100k.txt"
EDGE_LIMIT = 100_000


def main() -> None:
    if not SOURCE.exists():
        raise SystemExit(f"Source dataset not found: {SOURCE}")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    edge_count = 0
    with SOURCE.open("r", encoding="utf-8") as input_file, OUTPUT.open("w", encoding="utf-8", newline="") as output_file:
        for line in input_file:
            if not line.strip():
                continue
            output_file.write(line)
            edge_count += 1
            if edge_count == EDGE_LIMIT:
                break

    if edge_count != EDGE_LIMIT:
        raise SystemExit(f"Expected {EDGE_LIMIT} edges, found {edge_count}.")
    print(f"Created {OUTPUT.relative_to(ROOT)} with {edge_count} edges.")


if __name__ == "__main__":
    main()
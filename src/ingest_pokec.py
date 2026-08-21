import os
import time
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

URI = os.getenv("COGNODB_URI")
USERNAME = os.getenv("COGNODB_USERNAME", "cognodb")
PASSWORD = os.getenv("COGNODB_PASSWORD")
SOURCE = ROOT / "data" / "benchmark" / "pokec_100k.txt"
BATCH_SIZE = 5_000


def insert_batch(tx, rows: list[dict[str, str]]) -> None:
    tx.run(
        """
        UNWIND $rows AS row
        MERGE (source:Person {id: row.source})
        MERGE (target:Person {id: row.target})
        MERGE (source)-[:FRIEND]->(target)
        """,
        rows=rows,
    ).consume()


def main() -> None:
    if not URI or not PASSWORD:
        raise SystemExit(
            "CognoDB credentials are not configured. "
            "Set COGNODB_URI and COGNODB_PASSWORD in the local .env file."
        )
    if not SOURCE.exists():
        raise SystemExit(f"Dataset not found: {SOURCE}")

    driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
    total = 0
    started_at = time.perf_counter()
    try:
        driver.verify_connectivity()
        print("Connected to CognoDB.")

        with SOURCE.open("r", encoding="utf-8") as file, driver.session(database="neo4j") as session:
            batch: list[dict[str, str]] = []
            for line_number, line in enumerate(file, start=1):
                values = line.split()
                if not values:
                    continue
                if len(values) != 2:
                    raise ValueError(f"Expected two columns on line {line_number}: {line!r}")

                batch.append({"source": values[0], "target": values[1]})
                if len(batch) == BATCH_SIZE:
                    session.execute_write(insert_batch, batch)
                    total += len(batch)
                    print(f"Imported {total} relationships...")
                    batch.clear()

            if batch:
                session.execute_write(insert_batch, batch)
                total += len(batch)

        elapsed_seconds = time.perf_counter() - started_at
        relationships_per_second = total / elapsed_seconds if elapsed_seconds else 0
        print(f"Import complete: {total} relationships.")
        print(f"Elapsed seconds: {elapsed_seconds:.3f}")
        print(f"Relationships per second: {relationships_per_second:.2f}")
    except Exception as exc:
        raise SystemExit(f"CognoDB import failed after {total} relationships: {exc}") from exc
    finally:
        driver.close()


if __name__ == "__main__":
    main()
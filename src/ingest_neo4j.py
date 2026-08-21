import argparse
import os
import time
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

URI = os.getenv("NEO4J_URI")
USERNAME = os.getenv("NEO4J_USERNAME", "neo4j")
PASSWORD = os.getenv("NEO4J_PASSWORD")


def read_edges(path: Path):
    with path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            values = line.split()
            if not values:
                continue
            if len(values) != 2:
                raise ValueError(f"Expected two columns on line {line_number}: {line!r}")
            yield {"source": values[0], "target": values[1]}


def load_batch(tx, rows: list[dict[str, str]]) -> None:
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
    parser = argparse.ArgumentParser(
        description="Load the common Pokec benchmark dataset into Neo4j."
    )
    parser.add_argument(
        "--dataset",
        type=Path,
        default=ROOT / "data" / "benchmark" / "pokec_100k.txt",
    )
    parser.add_argument("--batch-size", type=int, default=1_000)
    args = parser.parse_args()

    if not URI or not PASSWORD:
        raise SystemExit(
            "Neo4j credentials are not configured. "
            "Set NEO4J_URI and NEO4J_PASSWORD in the local .env file."
        )
    if args.batch_size <= 0:
        raise SystemExit("Batch size must be positive.")
    if not args.dataset.exists():
        raise SystemExit(f"Dataset not found: {args.dataset}")

    driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
    relationship_count = 0
    node_ids: set[str] = set()
    started_at = time.perf_counter()
    try:
        driver.verify_connectivity()
        with driver.session() as session:
            batch: list[dict[str, str]] = []
            for row in read_edges(args.dataset):
                batch.append(row)
                node_ids.add(row["source"])
                node_ids.add(row["target"])
                if len(batch) == args.batch_size:
                    session.execute_write(load_batch, batch)
                    relationship_count += len(batch)
                    batch.clear()

            if batch:
                session.execute_write(load_batch, batch)
                relationship_count += len(batch)

        elapsed = time.perf_counter() - started_at
        print("Neo4j ingestion complete")
        print(f"Dataset: {args.dataset}")
        print(f"Relationships submitted: {relationship_count}")
        print(f"Unique nodes seen: {len(node_ids)}")
        print(f"Wall-clock time: {elapsed:.3f} s")
        if elapsed > 0:
            print(f"Relationships submitted/sec: {relationship_count / elapsed:.2f}")
            print(f"Nodes seen/sec: {len(node_ids) / elapsed:.2f}")
        print("Counts are client-side submitted/observed values; verify persisted counts separately.")
    except Exception as exc:
        raise SystemExit(
            f"Neo4j import failed after {relationship_count} submitted relationships: {exc}"
        ) from exc
    finally:
        driver.close()


if __name__ == "__main__":
    main()
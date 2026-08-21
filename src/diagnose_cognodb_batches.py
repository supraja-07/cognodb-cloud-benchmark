import os
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "benchmark" / "pokec_100k.txt"
BATCH_SIZE = 5_000
BATCH_LIMIT = 5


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


def counts(session) -> tuple[int, int]:
    nodes = session.run(
        "MATCH (node:Person) RETURN count(node) AS count"
    ).single()["count"]
    relationships = session.run(
        "MATCH ()-[relationship:FRIEND]->() RETURN count(relationship) AS count"
    ).single()["count"]
    return nodes, relationships


def main() -> None:
    uri = os.getenv("COGNODB_URI")
    username = os.getenv("COGNODB_USERNAME", "cognodb")
    password = os.getenv("COGNODB_PASSWORD")
    if not uri or not password:
        raise SystemExit("CognoDB credentials are not configured.")
    if not SOURCE.exists():
        raise SystemExit(f"Dataset not found: {SOURCE}")

    driver = GraphDatabase.driver(uri, auth=(username, password))
    try:
        driver.verify_connectivity()
        with driver.session(database="neo4j") as session:
            baseline_nodes, baseline_relationships = counts(session)
            print(f"Baseline nodes: {baseline_nodes}")
            print(f"Baseline relationships: {baseline_relationships}")

            batch: list[dict[str, str]] = []
            submitted = 0
            with SOURCE.open("r", encoding="utf-8") as file:
                for line in file:
                    values = line.split()
                    if not values:
                        continue
                    if len(values) != 2:
                        raise ValueError(f"Expected two columns: {line!r}")
                    batch.append({"source": values[0], "target": values[1]})
                    if len(batch) < BATCH_SIZE:
                        continue

                    session.execute_write(load_batch, batch)
                    submitted += len(batch)
                    nodes, relationships = counts(session)
                    print(
                        f"After batch {submitted // BATCH_SIZE}: "
                        f"submitted={submitted}, nodes={nodes}, relationships={relationships}, "
                        f"delta_relationships={relationships - baseline_relationships}"
                    )
                    batch.clear()
                    if submitted == BATCH_SIZE * BATCH_LIMIT:
                        break
    finally:
        driver.close()


if __name__ == "__main__":
    load_dotenv(ROOT / ".env")
    main()
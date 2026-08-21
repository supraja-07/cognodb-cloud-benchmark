import os
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "data" / "benchmark" / "query_ids.txt"
QUERY_ID_COUNT = 100


def main() -> None:
    load_dotenv(ROOT / ".env")
    uri = os.getenv("COGNODB_URI")
    username = os.getenv("COGNODB_USERNAME", "cognodb")
    password = os.getenv("COGNODB_PASSWORD")
    if not uri or not password:
        raise SystemExit(
            "CognoDB credentials are not configured. "
            "Set COGNODB_URI and COGNODB_PASSWORD in the local .env file."
        )

    driver = GraphDatabase.driver(uri, auth=(username, password))
    try:
        driver.verify_connectivity()
        with driver.session(database="neo4j") as session:
            records = session.run(
                """
                MATCH (source:Person)-[:FRIEND]->()
                RETURN DISTINCT source.id AS id
                ORDER BY toInteger(id)
                LIMIT $limit
                """,
                limit=QUERY_ID_COUNT,
            ).data()

        if len(records) != QUERY_ID_COUNT:
            raise SystemExit(
                f"Expected {QUERY_ID_COUNT} source IDs, found {len(records)}."
            )

        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT.write_text(
            "".join(f"{record['id']}\n" for record in records),
            encoding="utf-8",
        )
        print(f"Created {OUTPUT.relative_to(ROOT)} with {len(records)} IDs.")
    finally:
        driver.close()


if __name__ == "__main__":
    main()
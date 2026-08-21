import os
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

URI = os.getenv("NEO4J_URI")
USERNAME = os.getenv("NEO4J_USERNAME", "neo4j")
PASSWORD = os.getenv("NEO4J_PASSWORD")


def main() -> None:
    if not URI or not PASSWORD:
        raise SystemExit(
            "Neo4j credentials are not configured. "
            "Set NEO4J_URI and NEO4J_PASSWORD in the local .env file."
        )

    driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
    try:
        driver.verify_connectivity()
        with driver.session() as session:
            record = session.run("RETURN 1 AS ok").single()
            if not record or record["ok"] != 1:
                raise SystemExit("Neo4j connection test returned an unexpected result.")
            print("Connected: Neo4j Aura connection test (ok=1)")
    except Exception as exc:
        raise SystemExit(f"Neo4j connection failed: {exc}") from exc
    finally:
        driver.close()


if __name__ == "__main__":
    main()
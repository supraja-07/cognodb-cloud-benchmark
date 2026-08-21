import os
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")


def main() -> None:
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
            session.run("MATCH (node:Person) DETACH DELETE node").consume()
            person_count = session.run(
                "MATCH (node:Person) RETURN count(node) AS count"
            ).single()["count"]
            friend_count = session.run(
                "MATCH ()-[relationship:FRIEND]->() RETURN count(relationship) AS count"
            ).single()["count"]
            print(f"Person nodes after reset: {person_count}")
            print(f"FRIEND relationships after reset: {friend_count}")
    except Exception as exc:
        raise SystemExit(f"CognoDB reset failed: {exc}") from exc
    finally:
        driver.close()


if __name__ == "__main__":
    main()
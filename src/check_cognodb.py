import os
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

URI = os.getenv("COGNODB_URI")
USERNAME = os.getenv("COGNODB_USERNAME", "cognodb")
PASSWORD = os.getenv("COGNODB_PASSWORD")


def credentials_are_configured() -> bool:
    placeholders = {
        "your_connection_uri_here",
        "your_generated_password_here",
    }
    return bool(URI and PASSWORD and URI not in placeholders and PASSWORD not in placeholders)


def main() -> None:
    if not credentials_are_configured():
        raise SystemExit(
            "CognoDB credentials are not configured. "
            "Set COGNODB_URI and COGNODB_PASSWORD in the local .env file."
        )

    driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
    try:
        driver.verify_connectivity()
        with driver.session(database="neo4j") as session:
            result = session.run("RETURN 1 AS ok, 'CognoDB connection test' AS message")
            row = result.single()
            print(f"Connected: {row['message']} (ok={row['ok']})")
    except Exception as exc:
        raise SystemExit(f"CognoDB connection failed: {exc}") from exc
    finally:
        driver.close()


if __name__ == "__main__":
    main()

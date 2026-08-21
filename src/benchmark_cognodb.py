import argparse
import csv
import os
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
QUERY_IDS_PATH = ROOT / "data" / "benchmark" / "query_ids.txt"
WRITE_WORKLOAD_PATH = ROOT / "data" / "benchmark" / "write_workload.txt"
RESULTS_PATH = ROOT / "results"

READ_QUERIES = {
    "point_lookup": "MATCH (n:Person {id: $id}) RETURN n.id AS id",
    "indexed_lookup": "MATCH (n:Person) WHERE n.id = $id RETURN n.id AS id",
    "1_hop": "MATCH (n:Person {id: $id})-[:FRIEND]->(m) RETURN count(m) AS count",
    "2_hop": "MATCH (n:Person {id: $id})-[:FRIEND*2]->(m) RETURN count(m) AS count",
    "3_hop": "MATCH (n:Person {id: $id})-[:FRIEND*3]->(m) RETURN count(m) AS count",
    "aggregation": "MATCH (n:Person) RETURN count(n) AS count",
}


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * weight


def error_text(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"


def load_inputs() -> tuple[list[str], list[tuple[str, str]]]:
    if not QUERY_IDS_PATH.exists() or not WRITE_WORKLOAD_PATH.exists():
        raise SystemExit("Benchmark input files are missing. Generate them first.")

    query_ids = [line.strip() for line in QUERY_IDS_PATH.read_text(encoding="utf-8").splitlines() if line.strip()]
    write_pairs = []
    for line in WRITE_WORKLOAD_PATH.read_text(encoding="utf-8").splitlines():
        values = line.split()
        if values:
            if len(values) != 2:
                raise SystemExit(f"Invalid write workload row: {line!r}")
            write_pairs.append((values[0], values[1]))
    if not query_ids or not write_pairs:
        raise SystemExit("Benchmark input files must not be empty.")
    return query_ids, write_pairs


def run_query(driver, query: str, parameters: dict[str, str]) -> float:
    started_at = time.perf_counter()
    with driver.session(database="neo4j") as session:
        session.run(query, parameters).consume()
    return (time.perf_counter() - started_at) * 1000


def run_read_workloads(driver, query_ids: list[str], warmup: int, iterations: int) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    raw_rows = []
    summary_rows = []
    for workload, query in READ_QUERIES.items():
        for index in range(warmup):
            run_query(driver, query, {"id": query_ids[index % len(query_ids)]})

        latencies = []
        errors = 0
        for iteration in range(iterations):
            query_id = query_ids[iteration % len(query_ids)]
            try:
                latency_ms = run_query(driver, query, {"id": query_id})
                latencies.append(latency_ms)
                raw_rows.append({"workload": workload, "iteration": iteration + 1, "latency_ms": f"{latency_ms:.4f}", "success": True, "error": ""})
            except Exception as exc:
                errors += 1
                raw_rows.append({"workload": workload, "iteration": iteration + 1, "latency_ms": "", "success": False, "error": error_text(exc)})

        summary_rows.append({
            "workload": workload,
            "iterations": iterations,
            "completed": len(latencies),
            "errors": errors,
            "p50_ms": f"{percentile(latencies, 0.50):.4f}",
            "p95_ms": f"{percentile(latencies, 0.95):.4f}",
            "avg_ms": f"{statistics.fmean(latencies) if latencies else 0.0:.4f}",
        })
    return raw_rows, summary_rows


def run_concurrent_workload(driver, query_ids: list[str], write_pairs: list[tuple[str, str]], seconds: int, workers: int) -> tuple[list[dict[str, object]], float]:
    started_at = time.perf_counter()
    deadline = started_at + seconds
    lock = threading.Lock()
    rows: list[dict[str, object]] = []
    read_query = READ_QUERIES["point_lookup"]
    write_query = """
        MERGE (source:Person {id: $source})
        MERGE (target:Person {id: $target})
        MERGE (source)-[:FRIEND]->(target)
    """

    def worker(worker_number: int) -> None:
        operation_index = worker_number
        operation_kind = "read" if worker_number % 2 == 0 else "write"
        while time.perf_counter() < deadline:
            started_at = time.perf_counter()
            try:
                if operation_kind == "read":
                    query_id = query_ids[operation_index % len(query_ids)]
                    run_query(driver, read_query, {"id": query_id})
                else:
                    source, target = write_pairs[operation_index % len(write_pairs)]
                    run_query(driver, write_query, {"source": source, "target": target})
                row = {"operation": operation_kind, "latency_ms": f"{(time.perf_counter() - started_at) * 1000:.4f}", "success": True, "error": ""}
            except Exception as exc:
                row = {"operation": operation_kind, "latency_ms": "", "success": False, "error": error_text(exc)}
            with lock:
                rows.append(row)
            operation_index += 1

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(worker, worker_number) for worker_number in range(workers)]
        for future in futures:
            future.result()
    return rows, time.perf_counter() - started_at


def cleanup_write_workload(driver, write_pairs: list[tuple[str, str]]) -> None:
    targets = sorted({target for _, target in write_pairs})
    with driver.session(database="neo4j") as session:
        session.run(
            "MATCH (node:Person) WHERE node.id IN $targets DETACH DELETE node",
            targets=targets,
        ).consume()


def write_csv(path: Path, rows: list[dict[str, object]], fieldnames: list[str]) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the CognoDB benchmark workloads.")
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--concurrent-seconds", type=int, default=10)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.iterations < 100 or args.warmup < 0 or args.concurrent_seconds <= 0 or args.workers < 2:
        raise SystemExit("Use at least 100 iterations, a positive duration, and at least 2 workers.")

    load_dotenv(ROOT / ".env")
    uri = os.getenv("COGNODB_URI")
    username = os.getenv("COGNODB_USERNAME", "cognodb")
    password = os.getenv("COGNODB_PASSWORD")
    if not uri or not password:
        raise SystemExit("CognoDB credentials are not configured in the local .env file.")

    query_ids, write_pairs = load_inputs()
    RESULTS_PATH.mkdir(parents=True, exist_ok=True)
    driver = GraphDatabase.driver(uri, auth=(username, password))
    try:
        driver.verify_connectivity()
        raw_rows, summary_rows = run_read_workloads(driver, query_ids, args.warmup, args.iterations)
        write_csv(RESULTS_PATH / "cognodb_latency_raw.csv", raw_rows, ["workload", "iteration", "latency_ms", "success", "error"])
        write_csv(RESULTS_PATH / "cognodb_summary.csv", summary_rows, ["workload", "iterations", "completed", "errors", "p50_ms", "p95_ms", "avg_ms"])

        concurrent_rows = []
        concurrent_elapsed = 0.0
        try:
            concurrent_rows, concurrent_elapsed = run_concurrent_workload(driver, query_ids, write_pairs, args.concurrent_seconds, args.workers)
        finally:
            cleanup_write_workload(driver, write_pairs)

        successful = [row for row in concurrent_rows if row["success"]]
        duration = max(concurrent_elapsed, 0.001)
        write_csv(RESULTS_PATH / "cognodb_concurrent_raw.csv", concurrent_rows, ["operation", "latency_ms", "success", "error"])
        concurrent_summary = [{
            "workload": "concurrent_read_write",
            "duration_seconds": duration,
            "read_ops_per_sec": f"{sum(row['operation'] == 'read' and row['success'] for row in concurrent_rows) / duration:.2f}",
            "write_ops_per_sec": f"{sum(row['operation'] == 'write' and row['success'] for row in concurrent_rows) / duration:.2f}",
            "read_p95_ms": f"{percentile([float(row['latency_ms']) for row in successful if row['operation'] == 'read'], 0.95):.4f}",
            "write_p95_ms": f"{percentile([float(row['latency_ms']) for row in successful if row['operation'] == 'write'], 0.95):.4f}",
            "errors": sum(not row["success"] for row in concurrent_rows),
        }]
        write_csv(RESULTS_PATH / "cognodb_concurrent.csv", concurrent_summary, ["workload", "duration_seconds", "read_ops_per_sec", "write_ops_per_sec", "read_p95_ms", "write_p95_ms", "errors"])
        print(f"Wrote read results for {len(summary_rows)} workloads and {len(raw_rows)} measurements.")
        print(f"Wrote {len(concurrent_rows)} concurrent operations.")
    finally:
        driver.close()


if __name__ == "__main__":
    main()
import argparse
import os
import sys
import time
import statistics
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

from psycopg2.pool import ThreadedConnectionPool
from dotenv import load_dotenv
from db_utils import fetch_owner_ids, fetch_project_ids, generate_projects, generate_tasks, generate_users
from insert_users import insert_users_records
from insert_projects import insert_projects_records
from insert_tasks import insert_tasks_records

ALL_TABLES = ["users", "projects", "tasks"]

load_dotenv()

# ── Knobs ──────────────────────────────────────────────────────────────────────
WORKERS = 2           # concurrent DB connections
RECORDS_PER_WORKER = 10_000  # rows each worker inserts per round
PAGE_SIZE = 1_000      # rows per execute_values round-trip
ROUNDS = 3             # number of sustained load waves
OWNER_POOL_SIZE = 1_000
PROJECT_POOL_SIZE = 1_000
# ───────────────────────────────────────────────────────────────────────────────

def percentile(data: list[float], p: float) -> float:
    data_sorted = sorted(data)
    index = int(len(data_sorted) * p)
    return data_sorted[index]


def insert_worker(
    pool: ThreadedConnectionPool,
    tables: frozenset[str],
    owner_ids: list | None,
    project_ids: list | None,
) -> dict:
    n = RECORDS_PER_WORKER
    page_size = PAGE_SIZE

    result: dict = {"total_elapsed_s": 0.0}

    users = generate_users(n) if "users" in tables else None
    projects = generate_projects(owner_ids, n) if "projects" in tables else None
    tasks = generate_tasks(project_ids, n) if "tasks" in tables else None

    conn = pool.getconn()
    try:
        t0 = time.perf_counter()

        with conn:
            with conn.cursor() as cur:
                if users is not None:
                    t = time.perf_counter()
                    insert_users_records(cur, users, page_size)
                    result["users"] = {"rows": n, "elapsed_s": time.perf_counter() - t}

                if projects is not None:
                    t = time.perf_counter()
                    insert_projects_records(cur, projects, page_size)
                    result["projects"] = {"rows": n, "elapsed_s": time.perf_counter() - t}

                if tasks is not None:
                    t = time.perf_counter()
                    insert_tasks_records(cur, tasks, page_size)
                    result["tasks"] = {"rows": n, "elapsed_s": time.perf_counter() - t}

        result["total_elapsed_s"] = time.perf_counter() - t0

    finally:
        pool.putconn(conn)

    return result


def print_round_stats(round_num: int, results: list[dict], tables: frozenset[str]) -> dict[str, int]:
    wall_clock = max(r["total_elapsed_s"] for r in results)

    print(f"\n  Round {round_num} results:")
    print(f"    Workers    : {len(results):,}")
    print(f"    Wall-clock : {wall_clock:.2f}s")

    totals: dict[str, int] = {}

    for table in ALL_TABLES:
        if table not in tables:
            continue

        elapsed = [r[table]["elapsed_s"] for r in results]
        total_rows = sum(r[table]["rows"] for r in results)
        throughput = total_rows / wall_clock
        totals[table] = total_rows

        p50 = percentile(elapsed, 0.50)
        p95 = percentile(elapsed, 0.95)
        p99 = percentile(elapsed, 0.99)

        print(f"    {table.capitalize()} inserted          : {total_rows:,}")
        print(f"    {table.capitalize()} cluster throughput : {throughput:,.0f} rows/sec")
        print(f"    {table.capitalize()} latency ({RECORDS_PER_WORKER:,} rows/worker) — "
              f"p50={p50:.2f}s  p95={p95:.2f}s  p99={p99:.2f}s  "
              f"min={min(elapsed):.2f}s  avg={statistics.mean(elapsed):.2f}s  "
              f"max={max(elapsed):.2f}s")

    return totals


def fetch_fk_pools(dsn: str, tables: frozenset[str]) -> tuple[list | None, list | None]:
    owner_ids: list | None = None
    if "projects" in tables:
        print("Fetching owner IDs from users table...")
        owner_ids = fetch_owner_ids(dsn, OWNER_POOL_SIZE)
        if not owner_ids:
            raise RuntimeError(
                "No users found in the database. "
                "Run insert_users.py first to populate the users table."
            )
        print(f"Owner pool ready: {len(owner_ids):,} user IDs")

    project_ids: list | None = None
    if "tasks" in tables:
        print("Fetching project IDs from projects table...")
        project_ids = fetch_project_ids(dsn, PROJECT_POOL_SIZE)
        if not project_ids:
            raise RuntimeError(
                "No projects found in the database. "
                "Run insert_projects.py first to populate the projects table."
            )
        print(f"Project pool ready: {len(project_ids):,} project IDs")

    if owner_ids is not None or project_ids is not None:
        print()

    return owner_ids, project_ids


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Lakebase load test")
    parser.add_argument(
        "--tables",
        nargs="+",
        choices=ALL_TABLES,
        default=ALL_TABLES,
        metavar="TABLE",
        help=f"Tables to load-test. Choices: {ALL_TABLES}. Defaults to all.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=WORKERS,
        metavar="N",
        help=f"Number of concurrent DB connections (default: {WORKERS}).",
    )
    parser.add_argument(
        "--output-file",
        metavar="PATH",
        default=None,
        help="Append results to this file instead of printing to stdout.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    tables = frozenset(args.tables)

    _out_file = None
    _original_stdout = sys.stdout
    if args.output_file:
        _out_file = open(args.output_file, "a", buffering=1)
        sys.stdout = _out_file
        print(f"\n{'=' * 60}")
        print(f"Run started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'=' * 60}")

    try:
        _run(args, tables)
    finally:
        sys.stdout = _original_stdout
        if _out_file is not None:
            _out_file.close()


def _run(args: argparse.Namespace, tables: frozenset[str]) -> None:
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    workers = args.workers

    owner_ids, project_ids = fetch_fk_pools(dsn, tables)

    active = ", ".join(tables & frozenset(ALL_TABLES))
    print(f"Tables        : {active}")
    print(f"Config        : {workers} workers × {RECORDS_PER_WORKER:,} rows × {ROUNDS} rounds "
          f"= {workers * RECORDS_PER_WORKER * ROUNDS:,} total rows  |  page_size={PAGE_SIZE}")
    print("=" * 60)

    db_pool = ThreadedConnectionPool(minconn=workers, maxconn=workers, dsn=dsn)

    cumulative: dict[str, int] = {table: 0 for table in tables}

    try:
        for round_num in range(1, ROUNDS + 1):
            print(f"\nRound {round_num}/{ROUNDS} — launching {workers} workers...")
            round_results = []

            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {
                    executor.submit(
                        insert_worker, db_pool, tables, owner_ids, project_ids): wid
                    for wid in range(1, workers + 1)
                }
                for future in as_completed(futures):
                    result = future.result()  # re-raises any worker exception
                    round_results.append(result)

            totals = print_round_stats(round_num, round_results, tables)
            for table, count in totals.items():
                cumulative[table] += count
    finally:
        db_pool.closeall()

    print("\n" + "=" * 60)
    print("Load test complete.")
    print("Cumulative rows inserted:")
    for table, count in cumulative.items():
        print(f"  {table}: {count:,}")


if __name__ == "__main__":
    main()

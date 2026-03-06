import os
import time
import statistics
from concurrent.futures import ThreadPoolExecutor, as_completed

import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv
from db_utils import fetch_owner_ids, generate_projects, generate_users

load_dotenv()

# ── Knobs ──────────────────────────────────────────────────────────────────────
WORKERS = 10           # concurrent DB connections
RECORDS_PER_WORKER = 10_000  # rows each worker inserts per round
PAGE_SIZE = 1_000      # rows per execute_values round-trip
ROUNDS = 3             # number of sustained load waves
OWNER_POOL_SIZE = 1_000
# ───────────────────────────────────────────────────────────────────────────────

def insert_worker(dsn: str, owner_ids: list, n: int, page_size: int, worker_id: int) -> dict:
    users = generate_users(n)
    projects = generate_projects(owner_ids, n)

    conn = psycopg2.connect(dsn)
    try:
        t0 = time.perf_counter()
        with conn:
            with conn.cursor() as cur:
                extras.execute_values(
                    cur,
                    "INSERT INTO users (id, email, username) VALUES %s",
                    users,
                    page_size=page_size,
                )
                users_elapsed = time.perf_counter() - t0

                extras.execute_values(
                    cur,
                    "INSERT INTO projects (id, owner_id, name) VALUES %s",
                    projects,
                    page_size=page_size,
                )
                projects_elapsed = time.perf_counter() - t0
        total_elapsed = time.perf_counter() - t0
    finally:
        conn.close()

    return {
        "worker_id": worker_id,
        "users_rows": n,
        "users_elapsed_s": users_elapsed,
        "projects_rows": n,
        "projects_elapsed_s": projects_elapsed,
        "total_elapsed_s": total_elapsed,
    }


def print_round_stats(round_num: int, results: list[dict]) -> tuple:
    users_elapsed = [r["users_elapsed_s"] for r in results]
    projects_elapsed = [r["projects_elapsed_s"] for r in results]
    total_users = sum(r["users_rows"] for r in results)
    total_projects = sum(r["projects_rows"] for r in results)
    wall_clock = max(r["total_elapsed_s"] for r in results)

    users_throughput = total_users / wall_clock
    projects_throughput = total_projects / wall_clock

    print(f"\n  Round {round_num} results:")
    print(f"    Workers        : {len(results)}")
    print(f"    Users inserted : {total_users:,}")
    print(f"    Projects inserted : {total_projects:,}")
    print(f"    Wall-clock     : {wall_clock:.2f}s")
    print(f"    Users throughput    : {users_throughput:,.0f} rows/sec")
    print(f"    Projects throughput : {projects_throughput:,.0f} rows/sec")
    print(f"    Users elapsed — "
        f"min={min(users_elapsed):.2f}s  "
        f"avg={statistics.mean(users_elapsed):.2f}s  "
        f"max={max(users_elapsed):.2f}s")
    print(f"    Projects elapsed — "
        f"min={min(projects_elapsed):.2f}s  "
        f"avg={statistics.mean(projects_elapsed):.2f}s  "
        f"max={max(projects_elapsed):.2f}s")
    return total_users, total_projects


def main():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    print("Fetching owner IDs from users table...")
    owner_ids = fetch_owner_ids(dsn, OWNER_POOL_SIZE)
    if not owner_ids:
        raise RuntimeError(
            "No users found in the database. "
            "Run main.py first to populate the users table."
        )
    print(f"Owner pool ready: {len(owner_ids):,} user IDs\n")
    print(f"Config: {WORKERS} workers × {RECORDS_PER_WORKER:,} rows × {ROUNDS} rounds "
          f"= {WORKERS * RECORDS_PER_WORKER * ROUNDS:,} total rows  |  page_size={PAGE_SIZE}")
    print("=" * 60)

    cumulative_users = 0
    cumulative_projects = 0
    overall_start = time.perf_counter()

    for round_num in range(1, ROUNDS + 1):
        print(f"\nRound {round_num}/{ROUNDS} — launching {WORKERS} workers...")
        round_results = []

        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {
                pool.submit(insert_worker, dsn, owner_ids, RECORDS_PER_WORKER, PAGE_SIZE, wid): wid
                for wid in range(1, WORKERS + 1)
            }
            for future in as_completed(futures):
                result = future.result()  # re-raises any worker exception
                round_results.append(result)

        users, projects = print_round_stats(round_num, round_results)
        cumulative_users += users
        cumulative_projects += projects

    overall_elapsed = time.perf_counter() - overall_start
    print("\n" + "=" * 60)
    print("Load test complete.")
    print(f"  Total users inserted    : {cumulative_users:,}")
    print(f"  Total projects inserted : {cumulative_projects:,}")
    print(f"  Total wall-clock        : {overall_elapsed:.2f}s")
    print(f"  Users overall throughput    : {cumulative_users / overall_elapsed:,.0f} rows/sec")
    print(f"  Projects overall throughput : {cumulative_projects / overall_elapsed:,.0f} rows/sec")


if __name__ == "__main__":
    main()

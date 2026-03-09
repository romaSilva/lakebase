import os

import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv
from db_utils import fetch_owner_ids, generate_projects

load_dotenv()

NUM_RECORDS = 10_000
OWNER_POOL_SIZE = 1_000


def insert_projects_records(cur, projects: list, page_size: int = 1_000) -> None:
    extras.execute_values(
        cur,
        "INSERT INTO projects (id, owner_id, name) VALUES %s",
        projects,
        page_size=page_size,
    )


def main():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    owner_ids = fetch_owner_ids(dsn, OWNER_POOL_SIZE)
    if not owner_ids:
        raise RuntimeError(
            "No users found in the database. "
            "Run main.py first to populate the users table."
        )

    projects = generate_projects(owner_ids, NUM_RECORDS)

    conn = psycopg2.connect(dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                insert_projects_records(cur, projects)
        print(f"Inserted {NUM_RECORDS} records into projects.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

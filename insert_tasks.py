import os

import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv
from db_utils import fetch_project_ids, generate_tasks

load_dotenv()

NUM_RECORDS = 10_000
PROJECT_POOL_SIZE = 1_000


def insert_tasks_records(cur, tasks: list, page_size: int = 1_000) -> None:
    extras.execute_values(
        cur,
        "INSERT INTO tasks (id, project_id, title, tags, metadata) VALUES %s",
        tasks,
        page_size=page_size,
    )


def main():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    project_ids = fetch_project_ids(dsn, PROJECT_POOL_SIZE)
    if not project_ids:
        raise RuntimeError(
            "No projects found in the database. "
            "Run insert_projects.py first to populate the projects table."
        )

    tasks = generate_tasks(project_ids, NUM_RECORDS)

    conn = psycopg2.connect(dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                insert_tasks_records(cur, tasks)
        print(f"Inserted {NUM_RECORDS} records into tasks.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

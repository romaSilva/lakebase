
import os

import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv
from db_utils import generate_users

load_dotenv()

NUM_RECORDS = 10_000


def insert_users_records(cur, users: list, page_size: int = 1_000) -> None:
    extras.execute_values(
        cur,
        "INSERT INTO users (id, email, username) VALUES %s",
        users,
        page_size=page_size,
    )


def main():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    users = generate_users(NUM_RECORDS)

    conn = psycopg2.connect(dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                insert_users_records(cur, users)
        print(f"Inserted {NUM_RECORDS} records into users.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

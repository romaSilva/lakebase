
import os

import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv
from faker import Faker
from db_utils import generate_users

load_dotenv()

NUM_RECORDS = 10_000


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
                extras.execute_values(
                    cur,
                    "INSERT INTO users (id, email, username) VALUES %s",
                    users,
                )
        print(f"Inserted {NUM_RECORDS} records into users.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

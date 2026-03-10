import uuid
import random
import psycopg2
from psycopg2.extras import Json
from faker import Faker

def generate_users(n: int) -> list[tuple]:
    fake = Faker()
    return [
        (str(uuid.uuid4()), fake.email(), fake.user_name())
        for _ in range(n)
    ]

def generate_projects(owner_ids: list[str], n: int) -> list[tuple]:
    fake = Faker()
    return [
        (str(uuid.uuid4()), random.choice(owner_ids), fake.bs().title())
        for _ in range(n)
    ]

def generate_tasks(project_ids: list[str], n: int) -> list[tuple]:
    fake = Faker()
    return [
        (
            str(uuid.uuid4()),
            random.choice(project_ids),
            fake.sentence(),
            [fake.word() for _ in range(random.randint(2, 4))],
            Json({"source": fake.word(), "priority": random.randint(1, 5)}),
        )
        for _ in range(n)
    ]

def fetch_owner_ids(dsn: str, n: int) -> list[str]:
    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM users ORDER BY random() LIMIT %s", (n,))
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()

def fetch_project_ids(dsn: str, n: int) -> list[str]:
    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM projects ORDER BY random() LIMIT %s", (n,))
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()

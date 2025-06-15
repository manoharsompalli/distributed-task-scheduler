#connections = ((core_count * 2) + effective_spindle_count)
import os
import contextlib

from psycopg_pool import ConnectionPool
from psycopg import Cursor

# localhost 5432 username=postgres, password=manohar db=dvdrental
#conninfo = "postgresql://postgres:manohar@localhost:5432/dvdrental"


def make_connection_info():
    username = os.environ.get("POSTGRES_USER")
    password = os.environ.get("POSTGRES_PASSWORD")
    address = os.environ.get("POSTGRES_HOST")
    database = os.environ.get("POSTGRES_DB")
    return f"postgresql://{username}:{password}@{address}/{database}"


conninfo = make_connection_info()

_pool = ConnectionPool(conninfo=conninfo, min_size= 1, max_size=5, kwargs={"cursor_factory":Cursor})


@contextlib.contextmanager
def connection():
    with _pool.connection() as conn:
        with conn.cursor() as cur:
            yield cur


def execute(stmt, args):
    with connection() as conn:
        conn.execute(stmt, args)
        return conn


def fetchone(stmt, args):
    with connection() as conn:
        conn.execute(stmt, args)
        return conn.fetchone()


def fetchall(stmt, args):
    with connection() as conn:
        conn.execute(stmt, args)
        return conn.fetchall()

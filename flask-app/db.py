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


def write_user_files(user_id, file_name, mime_type, s3_bucket, s3_key):
    execute(
        f"""INSERT INTO public.user_files (user_id, file_name, mime_type, s3_bucket, s3_key)
        VALUES (%s, %s, %s, %s, %s);
        """,
        (user_id, file_name, mime_type, s3_bucket, s3_key)
    )


def read_user_files_by_id(file_id):
    return fetchone("SELECT * FROM public.user_files WHERE file_id = %s", (file_id,))


def write_to_user_story_schedule(user_id, story_name, schedule_time, image_id):
    execute(
        """INSERT INTO public.user_story_schedule (user_id, story_name, schedule_time, image_id)
           VALUES (%s, %s, %s, %s);""",
        (user_id, story_name, schedule_time, image_id)
    )


def read_user_story_schedule(user_id):
    return fetchall("SELECT * FROM public.user_story_schedule WHERE user_id = %s", (user_id,))


def write_to_users(name):
    execute("INSERT INTO public.users (name) VALUES (%s);", (name,))


def read_users(user_id):
    return fetchone("SELECT * FROM public.users WHERE user_id = %s", (user_id,))


def write_to_followers(follower_id, followee_id):
    execute("INSERT INTO public.followers (follower_id, followee_id) VALUES (%s, %s);", (follower_id, followee_id))


def read_followers_followee_id(user_id):
    return fetchall("SELECT * FROM public.followers WHERE followee_id = %s", (user_id,))


def read_followers_follower_id(user_id):
    return fetchall("SELECT * FROM public.followers WHERE follower_id = %s", (user_id,))


# curl -sSL https://install.python-poetry.org | POETRY_HOME=/etc/poetry python3 -
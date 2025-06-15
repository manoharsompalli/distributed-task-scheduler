import json
import time

from datetime import datetime, timedelta
from threading import Event, Thread
from pika import BasicProperties

from db import connection, fetchall
from producer import producer


class NormalJobScheduler(Thread):
    def __init__(self, stop_event, target, interval):
        super().__init__(daemon=True)
        self._stop_event = stop_event
        self.interval = interval
        self._target = target

    def run(self):
        while not self._stop_event.is_set():
            try:
                self._target()
            except Exception as e:
                print(f"[Scheduler] Error running target: {e}")
            time.sleep(self.interval)


def get_job_to_run_in_next_10_mins():
    now = datetime.utcnow()
    ten_mins_from_now = now + timedelta(minutes=10)
    get_jobs_query = """SELECT * FROM public.jobs 
        WHERE WHERE schedule_at BETWEEN %s AND %s AND picked_up_at IS NULL
        AND status = 'scheduled'
        FOR UPDATE SKIP LOCKED
        LIMIT 100"""
    update_query = """
    UPDATE public.jobs
    SET picked_up_at = %s,
        status = 'picked_up'
    WHERE job_id = %s
    """
    with connection as conn:
        conn.execute("BEGIN;")
        jobs = fetchall(get_jobs_query,  (now, ten_mins_from_now,))
        for job in jobs:
            job_id, task_id, payload = job
            message_body = json.dumps({"job_id": job_id, "task_id": task_id, "payload": payload})

            producer.basic_publish(exchange='job.basic', routing_key='job.basic.execute', body=message_body,
                                   properties=BasicProperties(content_type='application/json', delivery_mode=2))
            conn.execute(update_query, (now, job_id))
        conn.commit()


if __name__ == '__main__':
    t_event = Event()
    normal_thread = NormalJobScheduler(target= get_job_to_run_in_next_10_mins, stop_event=t_event, interval=1)
    normal_thread.start()

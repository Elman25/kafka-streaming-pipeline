import os
import time
from dataclasses import dataclass

import psycopg2

from .core import window_params


def _f(n, d):
    return float(os.environ.get(n, d))


@dataclass
class Settings:
    window: int
    lateness: int
    bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    topic: str = os.environ.get("TOPIC", "events")
    partitions: int = int(os.environ.get("PARTITIONS", 3))
    seed: int = int(os.environ.get("SEED", 42))
    n_events: int = int(os.environ.get("EVENTS", 30000))
    entities: int = int(os.environ.get("ENTITIES", 20))
    speed: float = _f("SPEED", 300)  # event-seconds per wall-second; 0 = as fast as possible
    late_rate: float = _f("LATE_RATE", 0.06)
    malformed_rate: float = _f("MALFORMED_RATE", 0.015)
    data_file: str = os.environ.get("DATA_FILE", "/data/stream.tsv")
    batch: int = int(os.environ.get("BATCH_SIZE", 500))


def load() -> Settings:
    w, l = window_params(os.environ.get("STUDENT_ID"))
    return Settings(window=w, lateness=l)


def connect(retries=30):
    for i in range(retries):
        try:
            return psycopg2.connect(
                host=os.environ.get("POSTGRES_HOST", "localhost"),
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"])
        except psycopg2.OperationalError:
            if i == retries - 1:
                raise
            time.sleep(2)

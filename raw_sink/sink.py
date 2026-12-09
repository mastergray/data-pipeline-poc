"""Single-instance Kafka consumer with durable Parquet batch boundaries."""
from collections import defaultdict
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import sqlite3  # Persist the original batch boundaries across consumer restarts.
import time

import boto3
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
import pyarrow as pa
import pyarrow.parquet as pq

TOPIC = "weather.observations.v1"
SCHEMA = pa.schema([
    ("station_id", pa.string()), ("event_id", pa.string()),
    ("event_time", pa.string()), ("ingested_at", pa.string()),
    ("air_temperature_c", pa.float64()), ("precipitation_mm", pa.float64()),
    ("kafka_partition", pa.int32()), ("kafka_offset", pa.int64()),
])


def write_object(client, key, rows):
    """Write one compressed Parquet object, retaining extra fields supplied by the producer."""
    # Use stable types even for an entire batch of missing measurements.
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    for name in sorted(set().union(*(row.keys() for row in rows)) - set(SCHEMA.names)):
        table = table.append_column(name, pa.array([row.get(name) for row in rows]))
    data = pa.BufferOutputStream()
    pq.write_table(table, data, compression="zstd")
    client.put_object(Bucket="lake", Key=key, Body=data.getvalue().to_pybytes())


def publish(consumer, client, messages):
    """Group a batch by partition and UTC event date, write every object, then commit offsets."""
    groups = defaultdict(list)
    ends = {}
    for message in messages:
        partition = message.partition()
        row = json.loads(message.value())
        timestamp = datetime.fromisoformat(row["event_time"])
        if timestamp.tzinfo is None:
            raise ValueError("event_time requires a UTC offset")
        date = timestamp.astimezone(timezone.utc).date()
        row.update(kafka_partition=partition, kafka_offset=message.offset())
        groups[partition, date].append(row)
        ends[partition] = message.offset() + 1
    for (partition, date), rows in groups.items():
        first = rows[0]["kafka_offset"]
        key = f"raw/weather_observations/event_date={date}/p{partition}-o{first}.parquet"
        write_object(client, key, rows)
    # A committed offset is the next offset to read in that partition. Commit only
    # after every PUT succeeds, so a crash can replay a partly written batch.
    offsets = [TopicPartition(TOPIC, p, end) for p, end in ends.items()]
    for result in consumer.commit(offsets=offsets, asynchronous=False):
        if result.error:
            raise KafkaException(result.error)
    print(f"Committed {len(messages)} observations to {len(groups)} files", flush=True)


def poll(consumer, timeout):
    """Wait up to timeout seconds for a record and surface Kafka errors to the caller."""
    msg = consumer.poll(timeout)
    if msg is not None and msg.error():
        raise KafkaException(msg.error())
    return msg


def remember(db, messages):
    """Record each partition’s half-open offset range and expected record count in one transaction."""
    offsets = defaultdict(list)
    for msg in messages:
        offsets[msg.partition()].append(msg.offset())
    with db:
        batch = db.execute("INSERT INTO batches DEFAULT VALUES").lastrowid
        db.executemany("INSERT INTO ranges VALUES (?, ?, ?, ?, ?)",
                       [(batch, p, values[0], values[-1] + 1, len(values))
                        for p, values in offsets.items()])


def read_range(consumer, partition, start, end, count):
    """Rebuild a journaled partition slice from Kafka and fail if its records are unavailable."""
    tp = TopicPartition(TOPIC, partition, start)
    low, high = consumer.get_watermark_offsets(tp, timeout=10)
    if low > start or high < end:
        raise RuntimeError(f"Partition {partition}: need [{start},{end}), Kafka has [{low},{high})")
    consumer.assign([tp])
    messages = []
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        msg = poll(consumer, 1)
        if msg is None:
            continue
        if msg.offset() >= end:
            break
        messages.append(msg)
        if msg.offset() == end - 1:
            if len(messages) == count and messages[0].offset() == start:
                return messages
            break
    raise RuntimeError(f"Could not recover {count} records from partition {partition} [{start},{end})")


def recover(consumer, db, client):
    """Finish journaled ranges beyond committed progress, then position each partition for polling."""
    topic = consumer.list_topics(TOPIC, timeout=15).topics[TOPIC]
    if topic.error:
        raise KafkaException(topic.error)
    partitions = [TopicPartition(TOPIC, p) for p in topic.partitions]
    positions = {}
    # On first use Kafka may still be electing the group coordinator.
    deadline = time.monotonic() + 60
    while True:
        try:
            committed = consumer.committed(partitions, timeout=10)
            break
        except KafkaException as exc:
            error = exc.args[0]
            transient = error.retriable() or error.code() in (
                KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_NOT_AVAILABLE,
                KafkaError.COORDINATOR_LOAD_IN_PROGRESS, KafkaError._TIMED_OUT)
            if not transient or time.monotonic() >= deadline:
                raise
            time.sleep(1)
    for tp in committed:
        low, high = consumer.get_watermark_offsets(tp, timeout=10)
        start = tp.offset
        if start < 0:
            first, = db.execute("SELECT MIN(start) FROM ranges WHERE partition=?", (tp.partition,)).fetchone()
            start = low if first is None else first
        if not low <= start <= high:
            raise RuntimeError(f"Partition {tp.partition}: resume offset {start} outside [{low},{high}]")
        positions[tp.partition] = start

    # A crash or manual rewind can leave a partition inside a recorded range.
    # Reread that whole range so each date gets its original first offset and
    # hence its original object key. MinIO keeps a version when that key is rewritten.
    for batch, in db.execute("SELECT id FROM batches ORDER BY id"):
        messages = []
        for p, start, end, count in db.execute(
                "SELECT partition,start,end,count FROM ranges WHERE batch=? ORDER BY partition", (batch,)):
            if positions[p] >= end:
                continue
            if positions[p] < start:
                raise RuntimeError(f"Journal gap in partition {p} at offset {positions[p]} before {start}")
            messages.extend(read_range(consumer, p, start, end, count))
            positions[p] = end
        if messages:
            publish(consumer, client, messages)
    consumer.assign([TopicPartition(TOPIC, p, start) for p, start in positions.items()])


def main():
    """Hold the single-writer lock and flush when the row limit or wall-clock deadline is reached."""
    limit = int(os.getenv("RAW_BATCH_SIZE", "5000"))
    interval = float(os.getenv("RAW_FLUSH_SECONDS", "30"))
    if limit <= 0 or not math.isfinite(interval) or interval <= 0:
        raise ValueError("Batch size and flush interval must be positive")
    state = Path("/state")
    with (state / "sink.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db = sqlite3.connect(state / "boundaries.sqlite3")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS batches (id INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS ranges (
                batch INTEGER, partition INTEGER, start INTEGER, end INTEGER, count INTEGER,
                PRIMARY KEY (batch, partition), UNIQUE (partition, start)
            );
        """)
        client = boto3.client("s3", endpoint_url=os.environ["MINIO_ENDPOINT"])
        consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BROKERS"], "group.id": "raw-sink",
                             "enable.auto.commit": False, "enable.auto.offset.store": False,
                             "allow.auto.create.topics": False, "auto.offset.reset": "error"})
        try:
            recover(consumer, db, client)
            messages = []
            deadline = None
            while True:
                timeout = 1 if deadline is None else max(0, min(1, deadline - time.monotonic()))
                msg = poll(consumer, timeout)
                if msg is not None:
                    messages.append(msg)
                    if deadline is None:
                        deadline = time.monotonic() + interval
                if messages and (len(messages) >= limit or time.monotonic() >= deadline):
                    # A timer-based batch could end at a different record on retry.
                    # Journal its boundaries before writing any objects. Kafka holds
                    # the payloads; SQLite only records how to reconstruct the batch.
                    remember(db, messages)
                    publish(consumer, client, messages)
                    messages.clear()
                    deadline = None
        finally:
            consumer.close()
            db.close()


if __name__ == "__main__":
    main()

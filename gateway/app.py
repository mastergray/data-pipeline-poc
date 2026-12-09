"""HTTP ingestion of historical weather observations."""
from concurrent.futures import Future  # Carry the Kafka delivery callback result to the HTTP handler.
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
import time

from confluent_kafka import KafkaException, Producer
from fastapi import FastAPI, HTTPException, Request
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

TOPIC = "weather.observations.v1"


class Reading(BaseModel):
    """Validate the sensor payload before the gateway adds broker-facing metadata."""

    # Class Fields

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    station_id: str = Field(min_length=1, pattern=r"\S")
    event_time: AwareDatetime
    air_temperature_c: float | None
    precipitation_mm: float | None


@asynccontextmanager
async def lifespan(app):
    """Share one producer across HTTP requests and flush pending sends on shutdown."""
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BROKERS"],
                         "enable.idempotence": True, "acks": "all", "message.timeout.ms": 5000})
    app.state.producer = producer
    try:
        yield
    finally:
        producer.flush(6)


app = FastAPI(lifespan=lifespan)


def utc(value: datetime) -> str:
    """Canonicalize offset-aware times so equivalent observations hash to the same ID."""
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@app.get("/health")
def health(request: Request):
    """Check that the producer can reach a broker and retrieve topic metadata."""
    try:
        request.app.state.producer.list_topics(timeout=2)
    except KafkaException:
        raise HTTPException(503, "Kafka unavailable")
    return {"ready": True}


@app.post("/readings", status_code=202)
def receive(reading: Reading, request: Request):
    """Publish one station-keyed observation and wait for its broker acknowledgement."""
    event = reading.model_dump()
    event["event_time"] = utc(reading.event_time)
    event["ingested_at"] = utc(datetime.now(timezone.utc))
    # The same station and UTC sample time identify the same physical observation
    # across replays. ingested_at records this HTTP arrival, so it can change.
    event["event_id"] = hashlib.sha256((reading.station_id + event["event_time"]).encode()).hexdigest()
    delivered = Future()
    producer = request.app.state.producer
    try:
        producer.produce(TOPIC, key=reading.station_id, value=json.dumps(event),
                         on_delivery=lambda error, message: delivered.set_result(error))
    except (BufferError, KafkaException):
        raise HTTPException(503, "Kafka publish unavailable")
    # produce() queues locally. poll() dispatches the broker delivery callback.
    # Waiting here makes HTTP 202 a usable checkpoint signal for the sensor.
    # The raw sink and ClickHouse can still be catching up when the response arrives.
    deadline = time.monotonic() + 6
    while not delivered.done() and time.monotonic() < deadline:
        producer.poll(.05)
    if not delivered.done() or delivered.result() is not None:
        raise HTTPException(503, "Kafka delivery unconfirmed")
    return {"event_id": event["event_id"]}

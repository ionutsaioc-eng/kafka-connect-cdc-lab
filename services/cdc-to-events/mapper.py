#!/usr/bin/env python3
"""Map Debezium row-change envelopes into business events.

Publishes two formats from the same CDC change:
  1) CloudEvents JSON  -> customer.events
  2) Avro (Schema Registry) -> customer.events.avro
"""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SOURCE_TOPIC = os.getenv("SOURCE_TOPIC", "dbserver1.kafka_db.customers")
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "customer.events")
AVRO_TOPIC = os.getenv("AVRO_TOPIC", "customer.events.avro")
GROUP_ID = os.getenv("GROUP_ID", "cdc-to-events")
SCHEMA_PATH = Path(os.getenv("AVRO_SCHEMA_PATH", "/app/schemas/CustomerEvent.avsc"))

OP_TO_TYPE = {
    "c": "com.example.CustomerCreated",
    "u": "com.example.CustomerUpdated",
    "d": "com.example.CustomerDeleted",
    "r": "com.example.CustomerSnapshot",
}


def unwrap_connect_json(message):
    """JsonConverter with schemas.enable=true wraps as {schema, payload}."""
    if message is None:
        return None
    if isinstance(message, dict) and "payload" in message and "schema" in message:
        return message["payload"]
    return message


def to_business_event(key, value) -> dict | None:
    payload = unwrap_connect_json(value)
    if not isinstance(payload, dict):
        return None

    op = payload.get("op")
    event_type = OP_TO_TYPE.get(op)
    if not event_type:
        return None

    # Snapshot (r) noise for a demo of business events - skip by default
    if op == "r" and os.getenv("EMIT_SNAPSHOTS", "false").lower() != "true":
        return None

    after = payload.get("after")
    before = payload.get("before")
    data = after if after is not None else before
    customer_id = None
    if isinstance(data, dict):
        customer_id = data.get("id")
    if customer_id is None:
        key_payload = unwrap_connect_json(key)
        if isinstance(key_payload, dict):
            customer_id = key_payload.get("id")

    source = payload.get("source") or {}
    ts_ms = payload.get("ts_ms")
    event_time = (
        datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        if ts_ms
        else datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )

    return {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": f"mysql/{source.get('db', 'kafka_db')}/{source.get('table', 'customers')}",
        "type": event_type,
        "time": event_time,
        "subject": f"customer/{customer_id}" if customer_id is not None else "customer/unknown",
        "datacontenttype": "application/json",
        "data": data,
        "data_before": before if op == "u" else None,
        "op": op,
    }


def to_avro_record(event: dict) -> dict:
    data = event.get("data") or {}
    return {
        "event_id": event["id"],
        "event_type": event["type"],
        "event_time": event["time"],
        "subject": event["subject"],
        "op": event["op"],
        "customer_id": data.get("id"),
        "first_name": data.get("first_name"),
        "last_name": data.get("last_name"),
        "email": data.get("email"),
        "created_at": data.get("created_at"),
    }


def wait_for_json_clients() -> tuple[KafkaConsumer, KafkaProducer]:
    while True:
        try:
            consumer = KafkaConsumer(
                SOURCE_TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")) if b else None,
                key_deserializer=lambda b: json.loads(b.decode("utf-8")) if b else None,
            )
            json_producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                key_serializer=lambda v: json.dumps(v, default=str).encode("utf-8")
                if v is not None
                else None,
            )
            return consumer, json_producer
        except NoBrokersAvailable:
            print("Kafka not ready, retrying...", flush=True)
            time.sleep(3)


def wait_for_avro_producer() -> SerializingProducer:
    schema_str = SCHEMA_PATH.read_text()

    while True:
        try:
            sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
            # Probe registry
            sr_client.get_subjects()

            def to_dict(obj, _ctx):
                return obj

            avro_serializer = AvroSerializer(sr_client, schema_str, to_dict)
            producer = SerializingProducer(
                {
                    "bootstrap.servers": BOOTSTRAP,
                    "key.serializer": StringSerializer("utf_8"),
                    "value.serializer": avro_serializer,
                }
            )
            print(
                f"Connected. {SOURCE_TOPIC} -> {EVENTS_TOPIC} (CloudEvents JSON) "
                f"+ {AVRO_TOPIC} (Avro/SR)",
                flush=True,
            )
            return producer
        except Exception as exc:
            print(f"Schema Registry not ready ({exc}), retrying...", flush=True)
            time.sleep(3)


def main() -> None:
    consumer, json_producer = wait_for_json_clients()
    avro_producer = wait_for_avro_producer()

    for msg in consumer:
        event = to_business_event(msg.key, msg.value)
        if event is None:
            continue

        key = {"id": (event.get("data") or {}).get("id")}
        json_producer.send(EVENTS_TOPIC, key=key, value=event)
        json_producer.flush()

        avro_record = to_avro_record(event)
        avro_key = str(avro_record.get("customer_id") or "unknown")
        avro_producer.produce(
            topic=AVRO_TOPIC,
            key=avro_key,
            value=avro_record,
            on_delivery=lambda err, _msg: print(f"avro delivery error: {err}", flush=True)
            if err
            else None,
        )
        avro_producer.flush()

        print(
            f"emitted {event['type']} subject={event['subject']} "
            f"-> {EVENTS_TOPIC} + {AVRO_TOPIC}",
            flush=True,
        )


if __name__ == "__main__":
    main()

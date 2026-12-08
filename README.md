# Kafka Connect CDC Lab (PoC)

A small, local proof of concept for **MySQL CDC ? Kafka ? Postgres replication** plus **event-grade CDC** (row changes ? business events).

Built with Docker Compose. Demo credentials only. **Not production-ready.**

## What it demonstrates

1. **Analytical / replication CDC** – Debezium captures MySQL row changes and a JDBC sink mirrors them into Postgres.
2. **Event-grade CDC** – the same CDC stream is mapped into:
   - CloudEvents-style **JSON** on `customer.events`
   - **Avro** on `customer.events.avro` (schema stored in Schema Registry)

```text
MySQL customers
  -> Debezium (raw envelope kept on Kafka)
       topic: dbserver1.kafka_db.customers     # landing / raw CDC
            |- JDBC sink + unwrap  -> Postgres.customers      # (1) replication
            |- cdc-to-events       -> customer.events         # (2a) CloudEvents JSON
            |- cdc-to-events       -> customer.events.avro    # (2b) Avro + Schema Registry
```

## Requirements

- Docker + Docker Compose v2
- ~4 GB free RAM for the stack
- Ports free: `2181`, `9092`, `29092`, `8081`, `8083`, `3306`  
  Postgres is published on **`15432`** (host) to avoid clashes with a local Postgres on `5432`/`5433`

## Quick start

```bash
git clone <your-repo-url> kafka-connect-lab
cd kafka-connect-lab

# Download Debezium MySQL connector into ./plugins (gitignored)
./scripts/fetch-plugins.sh

# Start the stack (Connect auto-registers connectors on startup)
docker compose up -d

# Exercise insert/update and print CDC + events + Postgres
./scripts/test-flow.sh
```

First boot can take a few minutes (image pulls + JDBC plugin install inside Connect).

## Stack

| Service         | Container          | Host port        |
|-----------------|--------------------|------------------|
| Zookeeper       | `kc-zookeeper`     | 2181             |
| Kafka           | `kc-kafka`         | 9092 / 29092     |
| Schema Registry | `kc-schema-registry` | 8081           |
| Kafka Connect   | `kc-connect`       | 8083             |
| MySQL           | `kc-mysql`         | 3306             |
| Postgres        | `kc-postgres`      | 15432 ? 5432     |
| kafkacat        | `kc-kafkacat`      | —                |
| Event mapper    | `kc-cdc-to-events` | —                |

Images are pinned to Confluent Platform **7.0.1** and Debezium **1.9.7** for a reproducible demo.

## Useful commands

```bash
# Connector status
python3 -c "import json,urllib.request as u; print(u.urlopen('http://localhost:8083/connectors').read().decode())"

# Raw Debezium envelope (op / before / after)
docker exec -it kc-kafkacat kafkacat -b kafka:9092 -t dbserver1.kafka_db.customers -C -o beginning -e

# CloudEvents JSON
docker exec -it kc-kafkacat kafkacat -b kafka:9092 -t customer.events -C -o beginning -e

# Avro (decoded via Schema Registry)
docker exec -it kc-kafkacat kafkacat -b kafka:9092 -t customer.events.avro \
  -s value=avro -r http://schema-registry:8081 -C -o beginning -e

# Schema Registry subjects
python3 -c "import urllib.request as u; print(u.urlopen('http://localhost:8081/subjects').read().decode())"

# Postgres replica
docker exec -it kc-postgres psql -U kafka -d kafka_db -c "SELECT * FROM customers;"
```

Re-register connectors manually (optional):

```bash
./scripts/register-connectors.sh
```

## Project layout

```text
connectors/                  # Kafka Connect connector configs
mysql-init/                  # MySQL schema + binlog settings
services/cdc-to-events/      # Long-running CDC -> events mapper
  mapper.py
  schemas/CustomerEvent.avsc
  requirements.txt
scripts/
  fetch-plugins.sh           # Download Debezium plugin
  connect-entrypoint.sh      # Start Connect + auto-register connectors
  register-connectors.sh
  test-flow.sh
docker-compose.yml
```

## Demo credentials

| System   | User  | Password |
|----------|-------|----------|
| MySQL    | kafka / root | kafka / rootpass |
| Postgres | kafka | kafka |

## Not for production

This PoC intentionally skips:

- authentication / TLS / ACLs
- Kafka replication factor > 1
- CloudEvents schema enforcement (JSON path is convention-only)
- exactly-once / DLQ / monitoring hardening
- multi-node Connect cluster

Use it to learn the flow, not as a deployable platform template.

## Tear down

```bash
docker compose down -v
```

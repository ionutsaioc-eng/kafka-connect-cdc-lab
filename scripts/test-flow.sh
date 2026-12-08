#!/usr/bin/env bash
set -euo pipefail

EMAIL="test.$(date +%s)@example.com"

echo "=== 1) INSERT (expect CustomerCreated) ==="
docker exec kc-mysql mysql -uroot -prootpass -e \
  "USE kafka_db; INSERT INTO customers (first_name, last_name, email) VALUES ('Flow', 'Tester', '${EMAIL}');"

sleep 6

ID="$(docker exec kc-mysql mysql -N -uroot -prootpass -e \
  "USE kafka_db; SELECT id FROM customers WHERE email='${EMAIL}';")"

echo "Inserted id=${ID}"

echo
echo "=== 2) UPDATE (expect CustomerUpdated) ==="
docker exec kc-mysql mysql -uroot -prootpass -e \
  "USE kafka_db; UPDATE customers SET last_name='Updated' WHERE id=${ID};"

sleep 4

echo
echo "=== Raw CDC envelope (landing topic) ==="
docker exec kc-kafkacat kafkacat -b kafka:9092 -t dbserver1.kafka_db.customers -C -o -1 -e -q || true

echo
echo "=== CloudEvents JSON (customer.events) ==="
docker exec kc-kafkacat kafkacat -b kafka:9092 -t customer.events -C -o -3 -e -q || true

echo
echo "=== Avro events (customer.events.avro via Schema Registry) ==="
docker exec kc-kafkacat kafkacat -b kafka:9092 -t customer.events.avro \
  -s value=avro -r http://schema-registry:8081 -C -o -3 -e -q || true

echo
echo "=== Schema Registry subjects ==="
python3 -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8081/subjects').read().decode())" || true

echo
echo "=== Analytical replica (Postgres customers) ==="
docker exec kc-postgres psql -U kafka -d kafka_db -c \
  "SELECT id, first_name, last_name, email FROM customers WHERE id=${ID};"

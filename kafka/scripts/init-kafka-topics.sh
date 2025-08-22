#!/bin/sh

echo "Waiting for kafka to be ready..."
sleep 10

KT="/opt/bitnami/kafka/bin/kafka-topics.sh"

# Wait for Kafka to be available
until $KT --bootstrap-server localhost:9092 --list; do
  echo "Waiting for Kafka..."
  sleep 5
done

echo "Creating kafka topics"
$KT --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic test-topic --replication-factor 1 --partitions 3

echo "Successfully created the following topics:"
$KT --bootstrap-server localhost:9092 --list

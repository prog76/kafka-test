# Kafka Test Environment with KRaft

A .NET application for testing Kafka stability with configurable producers and consumers, latency measurement, and Prometheus metrics.

## Features

- **KRaft mode** (no Zookeeper needed)
- **Latency measurement** from producer to consumer
- **Prometheus metrics** endpoint
- **JSON logging** every 10 seconds with detailed metrics
- **Configurable** via command line, environment variables, or appsettings.json
- **Kubernetes deployment** ready with Kustomize

## Quick Start

1. **Open in Dev Container**:
   - Open in VS Code with Dev Containers extension
   - Reopen in container when prompted

2. **Build Project**:
   ```bash
   dotnet build
   ```

## Usage
```bash
# Producer with custom settings
dotnet run --project src/KafkaTest -- \
    --Kafka:Mode=producer \
    --Kafka:RateLimit=200 \
    --Kafka:ConsumerGroup=test-group \
    --Kafka:Topic=test-topic \
    --Kafka:Brokers=localhost:9092

# Consumer
dotnet run --project src/KafkaTest -- \
    --Kafka:Mode=consumer \
    --Kafka:ConsumerGroup=test-group \
    --Kafka:Topic=test-topic \
    --Kafka:Brokers=localhost:9092
```

### Kubernetes Deployment
```bash
# Deploy to Kubernetes using Kustomize
kubectl apply -k deploy/
```

### Monitoring
```bash
# View Prometheus
open http://localhost:9090

# View application metrics
open http://localhost:8080/metrics

```

## Metrics

The application provides:

1. **JSON logs** every 10 seconds:
```json
{
  "timestamp": "2024-01-15T10:30:00Z",
  "mode": "producer",
  "consumerGroup": "test-group",
  "topic": "test-topic",
  "totalMessages": 1000,
  "messagesPerSecond": 100.5,
  "errors": 2,
  "averageLatencyMs": 15.2,
  "maxLatencyMs": 120.5
}
```

2. **Prometheus metrics** at `/metrics`:
   - `kafka_messages_produced_total`
   - `kafka_messages_consumed_total`
   - `kafka_errors_total`
   - `kafka_message_rate`
   - `kafka_message_latency` (histogram)

## Configuration Options

- **Mode**: `producer` or `consumer`
- **Rate Limit**: Messages per second (0 for unlimited)
- **Consumer Group**: Consumer group ID
- **Topic**: Kafka topic name
- **Brokers**: Comma-separated broker list

## Kafka Setup

Single-node Kafka with KRaft (no Zookeeper):
- Broker: localhost:9092
- Metrics: localhost:9094
- Pre-created topic: `test-topic` with 3 partitions

## Kubernetes Deployment

The application can be deployed to Kubernetes with Strimzi Kafka operator:

1. **Kafka Topic**: `deploy/kafka-topic.yaml` defines a KafkaTopic resource
2. **Producer**: `deploy/producer/` contains deployment for producer
3. **Consumer**: `deploy/consumer/` contains deployment for consumer
4. **Kustomization**: `deploy/kustomization.yaml` manages all resources

### Prerequisites
- Strimzi Kafka operator installed
- Kubernetes cluster with access to GHCR images

## Architecture

- **.NET 8** application with background service
- **Confluent.Kafka** client library
- **Prometheus** metrics endpoint
- **KRaft** mode Kafka (bitnami/kafka image)
- **Docker Compose** for local development
- **Kubernetes** deployment ready

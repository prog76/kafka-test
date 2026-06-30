# Kafka App Helm Chart Usage

## Install with default values
helm install kafka-app .

## Custom installation examples
helm install kafka-app . \
  --set namespace=production \
  --set consumer.replicas=3 \
  --set producer.env.Kafka__RateLimit=200 \
  --set producer.env.Kafka__Acks=leader \
  --set kafka.topic=prod-topic

## Override image
helm install kafka-app . \
  --set image=ghcr.io/your-org/kafka-test-app:latest

## Disable components
helm install kafka-app . \
  --set kafkaTopic.enabled=false \
  --set podMonitor.enabled=false

## Upgrade existing release
helm upgrade kafka-app . \
  --set consumer.replicas=5

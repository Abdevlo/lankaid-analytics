#!/bin/bash

# Start LANKA-ID Ingestion Service

set -e

echo "Starting LANKA-ID Event Ingestion Service..."

# Set environment variables
export KAFKA_BOOTSTRAP_SERVERS=${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}
export SECURITY_SALT_KEY=${SECURITY_SALT_KEY:-CHANGE-IN-PRODUCTION-SALT-2025}
export JWT_SECRET=${JWT_SECRET:-CHANGE-IN-PRODUCTION-JWT-SECRET-2025}
export ENCRYPTION_KEY=${ENCRYPTION_KEY:-CHANGE-PROD-KEY16}

# Build the project
echo "Building ingestion module..."
sbt "project ingestion" assembly

# Check if Kafka is running
echo "Checking Kafka connectivity..."
if ! nc -z localhost 9092; then
    echo "Error: Kafka is not running on localhost:9092"
    echo "Please start Kafka first: cd docker && docker-compose up -d"
    exit 1
fi

# Create Kafka topics if they don't exist
echo "Creating Kafka topics..."
kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.immigration \
    --partitions 3 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.identity \
    --partitions 3 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.tax \
    --partitions 5 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.transport \
    --partitions 3 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.business \
    --partitions 3 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.security \
    --partitions 2 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.raw.general \
    --partitions 3 \
    --replication-factor 1

kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic citizen.events.cleaned \
    --partitions 10 \
    --replication-factor 1

echo "Kafka topics created successfully"

# Start the ingestion service
echo "Starting ingestion service..."
java -Xmx2g \
     -Dconfig.file=modules/core/src/main/resources/application.conf \
     -jar modules/ingestion/target/scala-2.13/lankaid-ingestion-assembly-1.0.0.jar

echo "LANKA-ID Ingestion Service started on port 8080"
echo "Health check: curl http://localhost:8080/health"
echo "Submit event: curl -X POST http://localhost:8080/api/v1/events/submit -H 'Content-Type: application/json' -d '{...}'"
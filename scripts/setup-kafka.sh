#!/bin/bash

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

log() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] $1"
}

setup_kafka() {
    log "Setting up Kafka..."
    
    cd "$PROJECT_ROOT"
    
    # Start Kafka services
    docker-compose up -d zookeeper kafka kafka-ui
    
    # Wait for Kafka to be ready
    log "Waiting for Kafka to be ready..."
    until docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null; do
        sleep 5
    done
    
    # Create necessary topics
    log "Creating Kafka topics..."
    docker-compose exec kafka kafka-topics --create --topic etl_extraction_events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
    docker-compose exec kafka kafka-topics --create --topic etl_processing_events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
    docker-compose exec kafka kafka-topics --create --topic etl_loading_events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
    docker-compose exec kafka kafka-topics --create --topic raw_events --partitions 6 --replication-factor 1 --bootstrap-server localhost:9092
    
    log "Kafka setup completed successfully"
    echo "Kafka UI: http://localhost:8081"
}

setup_kafka
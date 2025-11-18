#!/usr/bin/env python3

import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from src.connectors.kafka_connector import KafkaConnector, KafkaEventProducer
from src.connectors.s3_connector import S3Connector, S3DataManager
import json
from datetime import datetime

def test_s3_connector():
    """Test S3 connector functionality"""
    print("Testing S3 Connector...")
    
    config = {
        'aws': {
            'access_key_id': 'test_key',
            'secret_access_key': 'test_secret',
            'region': 'us-east-1',
            'endpoint_url': 'http://localhost:9000'  # For MinIO
        }
    }
    
    try:
        s3_connector = S3Connector(config)
        s3_manager = S3DataManager(s3_connector, config)
        
        # Test data
        test_data = [
            {'id': 1, 'name': 'Test User 1', 'timestamp': datetime.now().isoformat()},
            {'id': 2, 'name': 'Test User 2', 'timestamp': datetime.now().isoformat()}
        ]
        
        # Store test data
        key = s3_manager.store_raw_data(test_data, 'test_source', datetime.now())
        print(f"✓ S3 data stored at: {key}")
        
        # List files
        files = s3_manager.list_raw_files('test_source')
        print(f"✓ Found {len(files)} raw files")
        
        return True
        
    except Exception as e:
        print(f"✗ S3 test failed: {e}")
        return False

def test_kafka_connector():
    """Test Kafka connector functionality"""
    print("Testing Kafka Connector...")
    
    config = {
        'kafka': {
            'bootstrap_servers': ['localhost:9092']
        }
    }
    
    try:
        kafka_connector = KafkaConnector(config)
        event_producer = KafkaEventProducer(kafka_connector)
        
        # Create topics
        kafka_connector.create_topic('test_topic', num_partitions=2)
        print("✓ Kafka topic created")
        
        # Produce test message
        kafka_connector.produce_message(
            topic='test_topic',
            value={'test': 'message', 'timestamp': datetime.now().isoformat()},
            key='test_key'
        )
        print("✓ Kafka message produced")
        
        # Produce event
        event_producer.send_extraction_event(
            source='test_source',
            record_count=100,
            status='success'
        )
        print("✓ Kafka event produced")
        
        return True
        
    except Exception as e:
        print(f"✗ Kafka test failed: {e}")
        return False

if __name__ == "__main__":
    print("Testing ETL Connectors...\n")
    
    s3_success = test_s3_connector()
    kafka_success = test_kafka_connector()
    
    print("\n" + "="*50)
    if s3_success and kafka_success:
        print("✓ All connector tests passed!")
    else:
        print("✗ Some connector tests failed!")
        sys.exit(1)
import json
import logging
from typing import List, Dict, Any, Optional, Callable
from kafka import KafkaProducer, KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, NoBrokersAvailable
import time
from datetime import datetime
from threading import Thread
import signal
import sys

logger = logging.getLogger(__name__)

class KafkaConnector:
    """Kafka connector for producing and consuming messages in the ETL pipeline"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.kafka_config = config.get('kafka', {})
        self.bootstrap_servers = self.kafka_config.get('bootstrap_servers', ['localhost:9092'])
        self.producer = None
        self.consumer = None
        self.admin_client = None
        self.running = False
        
    def create_producer(self, **kwargs) -> KafkaProducer:
        """Create and return a Kafka producer"""
        try:
            producer_config = {
                'bootstrap_servers': self.bootstrap_servers,
                'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
                'key_serializer': lambda k: str(k).encode('utf-8') if k else None,
                'acks': 'all',
                'retries': 3,
                'batch_size': 16384,
                'linger_ms': 10,
                'compression_type': 'gzip',
            }
            producer_config.update(kwargs)
            
            self.producer = KafkaProducer(**producer_config)
            logger.info("Kafka producer created successfully")
            return self.producer
            
        except NoBrokersAvailable as e:
            logger.error(f"No Kafka brokers available: {e}")
            raise
        except Exception as e:
            logger.error(f"Failed to create Kafka producer: {e}")
            raise
    
    def create_consumer(self, group_id: str, **kwargs) -> KafkaConsumer:
        """Create and return a Kafka consumer"""
        try:
            consumer_config = {
                'bootstrap_servers': self.bootstrap_servers,
                'group_id': group_id,
                'value_deserializer': lambda v: json.loads(v.decode('utf-8')) if v else None,
                'key_deserializer': lambda k: k.decode('utf-8') if k else None,
                'auto_offset_reset': 'earliest',
                'enable_auto_commit': False,
                'max_poll_records': 1000,
                'session_timeout_ms': 30000,
                'heartbeat_interval_ms': 10000,
            }
            consumer_config.update(kwargs)
            
            self.consumer = KafkaConsumer(**consumer_config)
            logger.info(f"Kafka consumer created successfully for group: {group_id}")
            return self.consumer
            
        except Exception as e:
            logger.error(f"Failed to create Kafka consumer: {e}")
            raise
    
    def create_topic(self, topic_name: str, num_partitions: int = 3, replication_factor: int = 1):
        """Create a Kafka topic if it doesn't exist"""
        try:
            if not self.admin_client:
                self.admin_client = KafkaAdminClient(
                    bootstrap_servers=self.bootstrap_servers,
                    client_id='etl_pipeline_admin'
                )
            
            # Check if topic already exists
            existing_topics = self.admin_client.list_topics()
            if topic_name in existing_topics:
                logger.info(f"Topic {topic_name} already exists")
                return
            
            topic = NewTopic(
                name=topic_name,
                num_partitions=num_partitions,
                replication_factor=replication_factor
            )
            
            self.admin_client.create_topics([topic])
            logger.info(f"Topic {topic_name} created successfully")
            
        except Exception as e:
            logger.error(f"Failed to create topic {topic_name}: {e}")
            raise
    
    def produce_message(self, topic: str, value: Dict, key: str = None, partition: int = None):
        """Produce a single message to Kafka topic"""
        if not self.producer:
            self.create_producer()
        
        try:
            future = self.producer.send(
                topic=topic,
                value=value,
                key=key,
                partition=partition
            )
            
            # Wait for message to be delivered
            result = future.get(timeout=10)
            logger.debug(f"Message produced to {result.topic}[{result.partition}] at offset {result.offset}")
            return result
            
        except KafkaError as e:
            logger.error(f"Failed to produce message to {topic}: {e}")
            raise
    
    def produce_batch(self, topic: str, messages: List[Dict], key_field: str = None):
        """Produce a batch of messages to Kafka topic"""
        if not self.producer:
            self.create_producer()
        
        successful = 0
        failed = 0
        
        for message in messages:
            try:
                key = message.get(key_field) if key_field else None
                self.producer.send(topic, value=message, key=key)
                successful += 1
            except Exception as e:
                logger.error(f"Failed to produce message: {e}")
                failed += 1
        
        # Flush to ensure all messages are sent
        self.producer.flush()
        logger.info(f"Batch production completed: {successful} successful, {failed} failed")
        
        return successful, failed
    
    def consume_messages(self, topic: str, group_id: str, process_callback: Callable, 
                        batch_size: int = 1000, timeout_ms: int = 1000):
        """Consume messages from Kafka topic and process them in batches"""
        consumer = self.create_consumer(group_id=group_id)
        consumer.subscribe([topic])
        
        self.running = True
        
        def shutdown_handler(signum, frame):
            logger.info("Shutting down Kafka consumer...")
            self.running = False
        
        signal.signal(signal.SIGINT, shutdown_handler)
        signal.signal(signal.SIGTERM, shutdown_handler)
        
        batch = []
        last_commit_time = time.time()
        
        try:
            while self.running:
                messages = consumer.poll(timeout_ms=timeout_ms, max_records=batch_size)
                
                for tp, message_batch in messages.items():
                    for message in message_batch:
                        try:
                            batch.append({
                                'value': message.value,
                                'key': message.key,
                                'offset': message.offset,
                                'partition': message.partition,
                                'timestamp': message.timestamp
                            })
                            
                            # Process batch when size reaches batch_size
                            if len(batch) >= batch_size:
                                self._process_batch(consumer, tp, batch, process_callback)
                                batch = []
                                
                        except Exception as e:
                            logger.error(f"Error processing message at offset {message.offset}: {e}")
                
                # Process remaining batch and commit offsets periodically
                current_time = time.time()
                if batch and (current_time - last_commit_time > 30 or len(batch) >= batch_size):
                    if batch:
                        self._process_batch(consumer, tp, batch, process_callback)
                        batch = []
                    consumer.commit()
                    last_commit_time = current_time
                
                # Small sleep to prevent tight loop
                time.sleep(0.1)
                
        except Exception as e:
            logger.error(f"Error in consumer loop: {e}")
        finally:
            # Process any remaining messages
            if batch:
                self._process_batch(consumer, tp, batch, process_callback)
                consumer.commit()
            
            consumer.close()
            logger.info("Kafka consumer closed")
    
    def _process_batch(self, consumer, topic_partition, batch, process_callback):
        """Process a batch of messages and commit offsets"""
        try:
            # Process the batch
            success = process_callback(batch)
            
            if success:
                # Find the maximum offset in the batch for this partition
                max_offset = max(msg['offset'] for msg in batch if msg['partition'] == topic_partition.partition)
                
                # Commit the offset (next message to read)
                consumer.seek(topic_partition, max_offset + 1)
                consumer.commit()
                
                logger.info(f"Processed batch of {len(batch)} messages, committed offset {max_offset + 1}")
            else:
                logger.error("Batch processing failed, offsets not committed")
                
        except Exception as e:
            logger.error(f"Error processing batch: {e}")
    
    def get_topic_metrics(self, topic: str) -> Dict[str, Any]:
        """Get metrics for a Kafka topic"""
        try:
            consumer = self.create_consumer(group_id='metrics_consumer')
            partitions = consumer.partitions_for_topic(topic)
            
            if not partitions:
                return {}
            
            topic_metrics = {
                'topic': topic,
                'partitions': len(partitions),
                'end_offsets': {},
                'beginning_offsets': {}
            }
            
            # Get end offsets (latest messages)
            topic_partitions = [TopicPartition(topic, p) for p in partitions]
            end_offsets = consumer.end_offsets(topic_partitions)
            beginning_offsets = consumer.beginning_offsets(topic_partitions)
            
            for tp in topic_partitions:
                topic_metrics['end_offsets'][tp.partition] = end_offsets[tp]
                topic_metrics['beginning_offsets'][tp.partition] = beginning_offsets[tp]
            
            consumer.close()
            return topic_metrics
            
        except Exception as e:
            logger.error(f"Failed to get topic metrics for {topic}: {e}")
            return {}
    
    def close(self):
        """Close producer and consumer connections"""
        if self.producer:
            self.producer.close()
            logger.info("Kafka producer closed")
        
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
        
        if self.admin_client:
            self.admin_client.close()
            logger.info("Kafka admin client closed")


class KafkaEventProducer:
    """High-level event producer for ETL pipeline events"""
    
    def __init__(self, kafka_connector: KafkaConnector):
        self.connector = kafka_connector
        self.topic_prefix = "etl_"
    
    def send_extraction_event(self, source: str, record_count: int, status: str, metadata: Dict = None):
        """Send data extraction event"""
        event = {
            'event_type': 'extraction',
            'source': source,
            'record_count': record_count,
            'status': status,
            'timestamp': datetime.utcnow().isoformat(),
            'metadata': metadata or {}
        }
        
        return self.connector.produce_message(
            topic=f"{self.topic_prefix}extraction_events",
            value=event,
            key=source
        )
    
    def send_processing_event(self, batch_id: str, record_count: int, status: str, errors: List = None):
        """Send data processing event"""
        event = {
            'event_type': 'processing',
            'batch_id': batch_id,
            'record_count': record_count,
            'status': status,
            'timestamp': datetime.utcnow().isoformat(),
            'errors': errors or []
        }
        
        return self.connector.produce_message(
            topic=f"{self.topic_prefix}processing_events",
            value=event,
            key=batch_id
        )
    
    def send_loading_event(self, target: str, record_count: int, status: str, duration: float = None):
        """Send data loading event"""
        event = {
            'event_type': 'loading',
            'target': target,
            'record_count': record_count,
            'status': status,
            'timestamp': datetime.utcnow().isoformat(),
            'duration_seconds': duration
        }
        
        return self.connector.produce_message(
            topic=f"{self.topic_prefix}loading_events",
            value=event,
            key=target
        )
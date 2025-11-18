import logging
from typing import List, Dict, Any, Generator
from datetime import datetime
from connectors.s3_connector import S3Connector, S3DataManager
from connectors.kafka_connector import KafkaConnector, KafkaEventProducer
import pandas as pd
from threading import Lock
import json

logger = logging.getLogger(__name__)

class DataExtractor:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.s3_connector = S3Connector(config.get('aws', {}))
        self.s3_manager = S3DataManager(self.s3_connector, config.get('aws', {}))
        self.kafka_connector = KafkaConnector(config.get('kafka', {}))
        self.event_producer = KafkaEventProducer(self.kafka_connector)
        self._lock = Lock()
        
    def extract_from_s3(self, date: datetime, source: str = None) -> List[Dict]:
        """Extract data from S3 for a specific date"""
        try:
            logger.info(f"Extracting data from S3 for date: {date}")
            
            # List files for the date
            files = self.s3_manager.list_raw_files(source, date) if source else []
            
            all_data = []
            for file_info in files:
                try:
                    data = self.s3_connector.read_json_file(
                        self.s3_manager.raw_bucket, 
                        file_info['key']
                    )
                    all_data.extend(data)
                    logger.debug(f"Extracted {len(data)} records from {file_info['key']}")
                except Exception as e:
                    logger.error(f"Failed to read {file_info['key']}: {e}")
                    continue
            
            # Send extraction event
            self.event_producer.send_extraction_event(
                source=source or 's3',
                record_count=len(all_data),
                status='success',
                metadata={'date': date.isoformat(), 'files_processed': len(files)}
            )
            
            logger.info(f"Successfully extracted {len(all_data)} records from S3")
            return all_data
            
        except Exception as e:
            logger.error(f"S3 extraction failed: {e}")
            self.event_producer.send_extraction_event(
                source=source or 's3',
                record_count=0,
                status='failed',
                metadata={'error': str(e)}
            )
            raise Exception(f"S3 extraction failed: {str(e)}")
    
    def extract_from_kafka(self, topic: str, group_id: str, batch_size: int = 1000) -> Generator[List[Dict], None, None]:
        """Extract data from Kafka topic as a generator for memory efficiency"""
        def process_batch_callback(batch):
            """Callback to process Kafka messages"""
            try:
                messages = [msg['value'] for msg in batch if msg['value']]
                logger.debug(f"Processing batch of {len(messages)} messages from Kafka")
                return messages
            except Exception as e:
                logger.error(f"Failed to process Kafka batch: {e}")
                return []
        
        try:
            logger.info(f"Starting Kafka extraction from topic: {topic}")
            
            # Create consumer and start consuming
            consumer = self.kafka_connector.create_consumer(
                group_id=group_id,
                max_poll_records=batch_size
            )
            
            batch = []
            consumer.subscribe([topic])
            
            while True:
                messages = consumer.poll(timeout_ms=1000, max_records=batch_size)
                
                if not messages:
                    if batch:
                        yield batch
                        batch = []
                    continue
                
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
                            
                            if len(batch) >= batch_size:
                                processed_batch = process_batch_callback(batch)
                                if processed_batch:
                                    yield processed_batch
                                batch = []
                                consumer.commit()
                                
                        except Exception as e:
                            logger.error(f"Error processing message at offset {message.offset}: {e}")
                
                # Small sleep to prevent tight loop
                import time
                time.sleep(0.1)
                
        except Exception as e:
            logger.error(f"Kafka extraction failed: {e}")
            raise Exception(f"Kafka extraction failed: {str(e)}")
    
    def extract_from_api(self, endpoint: str, params: Dict = None) -> List[Dict]:
        """Extract data from REST API"""
        try:
            import requests
            from requests.adapters import HTTPAdapter
            from urllib3.util.retry import Retry
            
            logger.info(f"Extracting data from API: {endpoint}")
            
            # Configure retry strategy
            session = requests.Session()
            retry_strategy = Retry(
                total=3,
                backoff_factor=1,
                status_forcelist=[429, 500, 502, 503, 504],
            )
            session.mount("http://", HTTPAdapter(max_retries=retry_strategy))
            session.mount("https://", HTTPAdapter(max_retries=retry_strategy))
            
            response = session.get(endpoint, params=params, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            records = data if isinstance(data, list) else [data]
            
            self.event_producer.send_extraction_event(
                source='api',
                record_count=len(records),
                status='success',
                metadata={'endpoint': endpoint}
            )
            
            logger.info(f"Successfully extracted {len(records)} records from API")
            return records
            
        except Exception as e:
            logger.error(f"API extraction failed: {e}")
            self.event_producer.send_extraction_event(
                source='api',
                record_count=0,
                status='failed',
                metadata={'error': str(e), 'endpoint': endpoint}
            )
            raise Exception(f"API extraction failed: {str(e)}")
    
    def extract(self, date: datetime, source: str = 's3', **kwargs) -> List[Dict]:
        """Main extraction method - handles different data sources"""
        try:
            if source == 's3':
                return self.extract_from_s3(date, kwargs.get('s3_source'))
            elif source == 'kafka':
                # For Kafka, we return the first batch (for compatibility)
                kafka_generator = self.extract_from_kafka(
                    kwargs.get('topic', 'raw_events'),
                    kwargs.get('group_id', 'etl_extractor'),
                    kwargs.get('batch_size', 1000)
                )
                return next(kafka_generator, [])
            elif source == 'api':
                return self.extract_from_api(
                    kwargs.get('endpoint'),
                    kwargs.get('params')
                )
            else:
                raise ValueError(f"Unsupported data source: {source}")
                
        except Exception as e:
            logger.error(f"Extraction failed for source {source}: {e}")
            raise
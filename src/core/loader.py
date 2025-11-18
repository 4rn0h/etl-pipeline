import logging
import pandas as pd
from typing import List, Dict, Any, Optional
from datetime import datetime
from connectors.database import DatabaseConnector
from connectors.s3_connector import S3Connector, S3DataManager
from connectors.kafka_connector import KafkaEventProducer
import psycopg2
from psycopg2.extras import execute_batch
import time
from threading import Lock

logger = logging.getLogger(__name__)

class DataLoader:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.db_connector = DatabaseConnector(config.get('database_url'))
        self.s3_connector = S3Connector(config.get('aws', {}))
        self.s3_manager = S3DataManager(self.s3_connector, config.get('aws', {}))
        self.event_producer = None
        self._lock = Lock()
        
        # Load configuration
        self.batch_size = config.get('processing', {}).get('batch_size', 1000)
        self.max_retries = config.get('processing', {}).get('max_retries', 3)
        self.retry_delay = config.get('processing', {}).get('retry_delay', 1)
    
    def set_event_producer(self, event_producer: KafkaEventProducer):
        """Set Kafka event producer for monitoring"""
        self.event_producer = event_producer
    
    def load_to_database(self, data: List[Dict], table: str = 'processed_events') -> bool:
        """Load data to PostgreSQL database"""
        if not data:
            logger.warning("No data to load to database")
            return True
        
        start_time = time.time()
        
        try:
            logger.info(f"Loading {len(data)} records to database table: {table}")
            
            # Connect to database
            self.db_connector.connect()
            
            # Prepare data for insertion
            prepared_data = self._prepare_data_for_db(data, table)
            
            # Insert in batches
            success_count = 0
            for i in range(0, len(prepared_data), self.batch_size):
                batch = prepared_data[i:i + self.batch_size]
                
                for attempt in range(self.max_retries):
                    try:
                        self._insert_batch(batch, table)
                        success_count += len(batch)
                        logger.debug(f"Inserted batch of {len(batch)} records")
                        break
                    except Exception as e:
                        if attempt == self.max_retries - 1:
                            logger.error(f"Failed to insert batch after {self.max_retries} attempts: {e}")
                            raise
                        else:
                            logger.warning(f"Batch insert attempt {attempt + 1} failed, retrying: {e}")
                            time.sleep(self.retry_delay * (attempt + 1))
            
            duration = time.time() - start_time
            
            # Send loading event
            if self.event_producer:
                self.event_producer.send_loading_event(
                    target='database',
                    record_count=success_count,
                    status='success',
                    duration=duration
                )
            
            logger.info(f"Successfully loaded {success_count} records to database in {duration:.2f}s")
            return True
            
        except Exception as e:
            logger.error(f"Database loading failed: {e}")
            
            if self.event_producer:
                self.event_producer.send_loading_event(
                    target='database',
                    record_count=0,
                    status='failed',
                    duration=time.time() - start_time
                )
            
            return False
        finally:
            self.db_connector.close()
    
    def _prepare_data_for_db(self, data: List[Dict], table: str) -> List[Dict]:
        """Prepare data for database insertion"""
        prepared = []
        
        for record in data:
            # Remove any internal metadata fields
            clean_record = {k: v for k, v in record.items() if not k.startswith('_')}
            
            # Ensure required fields for the table
            if table == 'processed_events':
                if 'event_id' not in clean_record:
                    clean_record['event_id'] = f"evt_{hash(str(clean_record))}"
                if 'processed_at' not in clean_record:
                    clean_record['processed_at'] = datetime.now().isoformat()
            
            prepared.append(clean_record)
        
        return prepared
    
    def _insert_batch(self, batch: List[Dict], table: str):
        """Insert a batch of records into the database"""
        if not batch:
            return
        
        # Get column names from first record
        columns = list(batch[0].keys())
        placeholders = ', '.join(['%s'] * len(columns))
        columns_str = ', '.join(columns)
        
        query = f"""
            INSERT INTO {table} ({columns_str})
            VALUES ({placeholders})
            ON CONFLICT (event_id) DO UPDATE SET
                {', '.join([f"{col} = EXCLUDED.{col}" for col in columns if col != 'event_id'])}
        """
        
        # Convert records to tuples in correct column order
        values = [tuple(record[col] for col in columns) for record in batch]
        
        with self.db_connector.conn.cursor() as cursor:
            execute_batch(cursor, query, values)
        self.db_connector.conn.commit()
    
    def load_to_s3(self, data: List[Dict], process_name: str, date: datetime = None) -> str:
        """Load processed data to S3"""
        if not data:
            logger.warning("No data to load to S3")
            return ""
        
        start_time = time.time()
        date = date or datetime.now()
        
        try:
            logger.info(f"Loading {len(data)} records to S3 for process: {process_name}")
            
            # Store processed data
            s3_key = self.s3_manager.store_processed_data(
                data=data,
                process_name=process_name,
                date=date,
                file_format='json'
            )
            
            duration = time.time() - start_time
            
            # Send loading event
            if self.event_producer:
                self.event_producer.send_loading_event(
                    target='s3',
                    record_count=len(data),
                    status='success',
                    duration=duration
                )
            
            logger.info(f"Successfully loaded {len(data)} records to S3 in {duration:.2f}s")
            return s3_key
            
        except Exception as e:
            logger.error(f"S3 loading failed: {e}")
            
            if self.event_producer:
                self.event_producer.send_loading_event(
                    target='s3',
                    record_count=0,
                    status='failed',
                    duration=time.time() - start_time
                )
            
            raise
    
    def load_to_data_warehouse(self, data: List[Dict], schema: str = 'public') -> bool:
        """Load data to data warehouse (example implementation)"""
        # This would be implemented for specific data warehouses like Redshift, BigQuery, etc.
        logger.info(f"Loading {len(data)} records to data warehouse")
        
        # Example implementation for future expansion
        try:
            # Implement data warehouse specific loading logic
            # For now, we'll just log and return success
            logger.info("Data warehouse loading not yet implemented")
            return True
            
        except Exception as e:
            logger.error(f"Data warehouse loading failed: {e}")
            return False
    
    def load_to_kafka(self, data: List[Dict], topic: str) -> bool:
        """Load data to Kafka topic"""
        if not data:
            logger.warning("No data to load to Kafka")
            return True
        
        start_time = time.time()
        
        try:
            from connectors.kafka_connector import KafkaConnector
            
            logger.info(f"Loading {len(data)} records to Kafka topic: {topic}")
            
            kafka_connector = KafkaConnector(self.config.get('kafka', {}))
            
            # Produce messages in batches
            successful, failed = kafka_connector.produce_batch(
                topic=topic,
                messages=data,
                key_field='event_id'
            )
            
            duration = time.time() - start_time
            
            # Send loading event
            if self.event_producer:
                self.event_producer.send_loading_event(
                    target='kafka',
                    record_count=successful,
                    status='success' if failed == 0 else 'partial',
                    duration=duration
                )
            
            logger.info(f"Successfully loaded {successful} records to Kafka in {duration:.2f}s (failed: {failed})")
            return failed == 0
            
        except Exception as e:
            logger.error(f"Kafka loading failed: {e}")
            
            if self.event_producer:
                self.event_producer.send_loading_event(
                    target='kafka',
                    record_count=0,
                    status='failed',
                    duration=time.time() - start_time
                )
            
            return False
    
    def load(self, data: List[Dict], target: str = 'database', **kwargs) -> bool:
        """Main loading method - handles different data targets"""
        try:
            if target == 'database':
                return self.load_to_database(data, kwargs.get('table', 'processed_events'))
            elif target == 's3':
                s3_key = self.load_to_s3(
                    data, 
                    kwargs.get('process_name', 'default'),
                    kwargs.get('date', datetime.now())
                )
                return bool(s3_key)
            elif target == 'data_warehouse':
                return self.load_to_data_warehouse(data, kwargs.get('schema', 'public'))
            elif target == 'kafka':
                return self.load_to_kafka(data, kwargs.get('topic', 'processed_events'))
            else:
                raise ValueError(f"Unsupported data target: {target}")
                
        except Exception as e:
            logger.error(f"Loading failed for target {target}: {e}")
            return False
    
    def create_database_tables(self):
        """Create necessary database tables if they don't exist"""
        try:
            self.db_connector.connect()
            
            tables_sql = [
                """
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id VARCHAR(50) PRIMARY KEY,
                    user_id VARCHAR(50) NOT NULL,
                    event_type VARCHAR(100) NOT NULL,
                    event_timestamp TIMESTAMP NOT NULL,
                    amount DECIMAL(15,2),
                    currency VARCHAR(10),
                    device_type VARCHAR(50),
                    location VARCHAR(100),
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    batch_id VARCHAR(100),
                    record_hash VARCHAR(32),
                    full_name VARCHAR(200),
                    age INTEGER,
                    age_group VARCHAR(20),
                    amount_category VARCHAR(20)
                );
                """,
                """
                CREATE INDEX IF NOT EXISTS idx_events_user_id ON processed_events(user_id);
                """,
                """
                CREATE INDEX IF NOT EXISTS idx_events_timestamp ON processed_events(event_timestamp);
                """,
                """
                CREATE INDEX IF NOT EXISTS idx_events_batch_id ON processed_events(batch_id);
                """,
                """
                CREATE INDEX IF NOT EXISTS idx_events_record_hash ON processed_events(record_hash);
                """
            ]
            
            for sql in tables_sql:
                self.db_connector.execute_query(sql)
            
            logger.info("Database tables created/verified successfully")
            
        except Exception as e:
            logger.error(f"Failed to create database tables: {e}")
            raise
        finally:
            self.db_connector.close()
import logging
from typing import Dict, Any, List
from datetime import datetime
from .extractor import DataExtractor
from .transformer import DataTransformer
from .loader import DataLoader
from utils.monitoring import PipelineMonitor
from connectors.kafka_connector import KafkaConnector, KafkaEventProducer

logger = logging.getLogger(__name__)

class ETLPipeline:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.extractor = DataExtractor(config)
        self.transformer = DataTransformer(config)
        self.loader = DataLoader(config)
        self.monitor = PipelineMonitor(config)
        
        # Setup Kafka event producer
        kafka_connector = KafkaConnector(config.get('kafka', {}))
        self.event_producer = KafkaEventProducer(kafka_connector)
        
        # Connect event producer to components
        self.transformer.set_event_producer(self.event_producer)
        self.loader.set_event_producer(self.event_producer)
        
        self.logger = logging.getLogger(__name__)
    
    def run(self, date: datetime, source: str = 's3', target: str = 'database', **kwargs) -> bool:
        """Execute the complete ETL pipeline"""
        try:
            self.monitor.start_pipeline_run(date)
            self.logger.info(f"Starting ETL pipeline for date: {date}")
            
            # Extract
            self.logger.info("Starting data extraction")
            raw_data = self.extractor.extract(date, source, **kwargs)
            self.monitor.record_extraction_metrics(len(raw_data))
            self.logger.info(f"Extracted {len(raw_data)} raw records")
            
            # Transform
            self.logger.info("Starting data transformation")
            processed_data = self.transform_data(raw_data)
            self.monitor.record_transformation_metrics(len(processed_data))
            self.logger.info(f"Transformed {len(processed_data)} records")
            
            # Load
            self.logger.info("Starting data loading")
            success = self.loader.load(processed_data, target, **kwargs)
            self.monitor.record_loading_metrics(success)
            self.logger.info(f"Loading completed with success: {success}")
            
            self.monitor.complete_pipeline_run(success)
            return success
            
        except Exception as e:
            self.logger.error(f"Pipeline failed: {str(e)}")
            self.monitor.record_failure(str(e))
            return False
    
    def transform_data(self, data: List[Dict]) -> List[Dict]:
        """Apply transformation logic with batch processing"""
        if not data:
            return []
        
        # Process in batches for memory efficiency
        batch_size = self.config.get('processing', {}).get('batch_size', 1000)
        all_processed = []
        
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{i//batch_size}"
            
            processed_batch = self.transformer.transform_batch(batch, batch_id)
            all_processed.extend(processed_batch)
            
            self.logger.debug(f"Processed batch {batch_id} with {len(processed_batch)} records")
        
        return all_processed
    
    def run_streaming(self, source: str = 'kafka', target: str = 'database', **kwargs):
        """Run pipeline in streaming mode for continuous processing"""
        self.logger.info("Starting streaming ETL pipeline")
        
        try:
            # Create Kafka data stream
            kafka_stream = self.extractor.extract_from_kafka(
                topic=kwargs.get('topic', 'raw_events'),
                group_id=kwargs.get('group_id', 'etl_streaming'),
                batch_size=kwargs.get('batch_size', 1000)
            )
            
            # Process stream
            for batch in kafka_stream:
                if batch:
                    try:
                        # Transform batch
                        transformed_batch = self.transformer.transform_batch(batch)
                        
                        # Load batch
                        if transformed_batch:
                            self.loader.load(transformed_batch, target, **kwargs)
                        
                        self.logger.debug(f"Processed streaming batch with {len(transformed_batch)} records")
                        
                    except Exception as e:
                        self.logger.error(f"Stream processing batch failed: {e}")
                        continue
            
        except Exception as e:
            self.logger.error(f"Streaming pipeline failed: {e}")
            raise
    
    def initialize(self):
        """Initialize pipeline components"""
        try:
            self.logger.info("Initializing ETL pipeline")
            
            # Create database tables
            self.loader.create_database_tables()
            
            # Create Kafka topics
            kafka_connector = KafkaConnector(self.config.get('kafka', {}))
            topics = [
                'etl_extraction_events',
                'etl_processing_events', 
                'etl_loading_events',
                'raw_events',
                'processed_events'
            ]
            
            for topic in topics:
                kafka_connector.create_topic(topic, num_partitions=3)
            
            self.logger.info("ETL pipeline initialized successfully")
            
        except Exception as e:
            self.logger.error(f"Pipeline initialization failed: {e}")
            raise
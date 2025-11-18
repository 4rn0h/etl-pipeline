#!/usr/bin/env python3

import logging
import sys
import os
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
import argparse
import time
from threading import Thread, Event
import signal

# Add project root to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from src.core.pipeline import ETLPipeline
from src.core.extractor import DataExtractor
from src.core.transformer import DataTransformer
from src.core.loader import DataLoader
from src.connectors.kafka_connector import KafkaConnector, KafkaEventProducer
from src.connectors.s3_connector import S3Connector, S3DataManager
from src.connectors.database import DatabaseConnector
from src.utils.config import load_config
from src.utils.monitoring import PipelineMonitor
from src.utils.logger import setup_logging

logger = logging.getLogger(__name__)

class DailyProcessingJob:
    """Main daily ETL processing job"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.pipeline = ETLPipeline(config)
        self.extractor = DataExtractor(config)
        self.transformer = DataTransformer(config)
        self.loader = DataLoader(config)
        self.monitor = PipelineMonitor(config)
        self.running = Event()
        self.running.set()
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully"""
        logger.info(f"Received signal {signum}, shutting down...")
        self.running.clear()
    
    def initialize(self):
        """Initialize the job and all components"""
        try:
            logger.info("Initializing daily processing job...")
            
            # Initialize pipeline
            self.pipeline.initialize()
            
            # Create necessary database tables
            self.loader.create_database_tables()
            
            # Verify connections
            self._verify_connections()
            
            logger.info("Daily processing job initialized successfully")
            return True
            
        except Exception as e:
            logger.error(f"Failed to initialize daily processing job: {e}")
            return False
    
    def _verify_connections(self):
        """Verify all required connections are working"""
        try:
            # Test database connection
            db_connector = DatabaseConnector(self.config.get('database_url'))
            db_connector.connect()
            db_connector.close()
            logger.info("Database connection: OK")
            
            # Test S3 connection
            s3_connector = S3Connector(self.config.get('aws', {}))
            buckets = s3_connector.list_buckets()
            logger.info(f"S3 connection: OK (found {len(buckets)} buckets)")
            
            # Test Kafka connection
            kafka_connector = KafkaConnector(self.config.get('kafka', {}))
            kafka_connector.create_producer()
            kafka_connector.close()
            logger.info("Kafka connection: OK")
            
        except Exception as e:
            logger.error(f"Connection verification failed: {e}")
            raise
    
    def process_date(self, target_date: datetime, sources: List[str] = None) -> Dict[str, Any]:
        """
        Process data for a specific date
        
        Args:
            target_date: Date to process
            sources: List of data sources to process (default: all configured sources)
        
        Returns:
            Dictionary with processing results
        """
        results = {
            'date': target_date.isoformat(),
            'sources_processed': [],
            'total_records': 0,
            'successful_sources': 0,
            'failed_sources': 0,
            'start_time': datetime.now().isoformat(),
            'end_time': None
        }
        
        try:
            logger.info(f"Starting daily processing for date: {target_date.strftime('%Y-%m-%d')}")
            
            # Get sources to process
            sources_to_process = sources or self.config.get('data_sources', {}).keys()
            
            for source in sources_to_process:
                source_config = self.config.get('data_sources', {}).get(source, {})
                if not source_config.get('enabled', True):
                    logger.info(f"Skipping disabled source: {source}")
                    continue
                
                source_result = self._process_source(source, target_date, source_config)
                results['sources_processed'].append(source_result)
                
                if source_result['status'] == 'success':
                    results['successful_sources'] += 1
                    results['total_records'] += source_result.get('records_processed', 0)
                else:
                    results['failed_sources'] += 1
            
            results['end_time'] = datetime.now().isoformat()
            results['overall_status'] = 'success' if results['failed_sources'] == 0 else 'partial'
            
            logger.info(f"Daily processing completed: {results['successful_sources']} successful, "
                       f"{results['failed_sources']} failed, {results['total_records']} total records")
            
            return results
            
        except Exception as e:
            logger.error(f"Daily processing failed: {e}")
            results['end_time'] = datetime.now().isoformat()
            results['overall_status'] = 'failed'
            results['error'] = str(e)
            return results
    
    def _process_source(self, source: str, target_date: datetime, source_config: Dict) -> Dict[str, Any]:
        """Process a single data source"""
        source_result = {
            'source': source,
            'status': 'unknown',
            'records_processed': 0,
            'start_time': datetime.now().isoformat(),
            'end_time': None,
            'error': None
        }
        
        try:
            logger.info(f"Processing source: {source} for date: {target_date.strftime('%Y-%m-%d')}")
            
            # Extract data
            extract_config = source_config.get('extract', {})
            raw_data = self.extractor.extract(target_date, source, **extract_config)
            
            if not raw_data:
                logger.warning(f"No data found for source {source} on {target_date}")
                source_result['status'] = 'success'
                source_result['records_processed'] = 0
                return source_result
            
            # Transform data
            transform_config = source_config.get('transform', {})
            self.transformer.set_quality_rules(transform_config.get('quality_rules', {}))
            processed_data = self.transformer.transform_batch(raw_data)
            
            # Load data
            load_config = source_config.get('load', {})
            target = load_config.get('target', 'database')
            success = self.loader.load(processed_data, target, **load_config)
            
            if success:
                source_result['status'] = 'success'
                source_result['records_processed'] = len(processed_data)
                logger.info(f"Successfully processed {len(processed_data)} records from {source}")
            else:
                source_result['status'] = 'failed'
                source_result['error'] = 'Loading failed'
                logger.error(f"Failed to load data from {source}")
            
            return source_result
            
        except Exception as e:
            logger.error(f"Failed to process source {source}: {e}")
            source_result['status'] = 'failed'
            source_result['error'] = str(e)
            return source_result
        finally:
            source_result['end_time'] = datetime.now().isoformat()
    
    def process_yesterday(self) -> Dict[str, Any]:
        """Process data for yesterday"""
        yesterday = datetime.now() - timedelta(days=1)
        return self.process_date(yesterday)
    
    def process_date_range(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        """Process data for a range of dates"""
        results = []
        current_date = start_date
        
        while current_date <= end_date:
            if not self.running.is_set():
                logger.info("Processing interrupted by shutdown signal")
                break
                
            logger.info(f"Processing date: {current_date.strftime('%Y-%m-%d')}")
            result = self.process_date(current_date)
            results.append(result)
            
            # Move to next day
            current_date += timedelta(days=1)
            
            # Small delay between days to avoid overwhelming systems
            time.sleep(5)
        
        return results
    
    def run_streaming(self, sources: List[str] = None):
        """Run in streaming mode for real-time processing"""
        logger.info("Starting streaming processing mode")
        
        try:
            while self.running.is_set():
                # Process any new data that arrived since last run
                current_time = datetime.now()
                
                # Process last hour of data in streaming mode
                start_time = current_time - timedelta(hours=1)
                
                for source in sources or self.config.get('streaming_sources', []):
                    if not self.running.is_set():
                        break
                    
                    try:
                        logger.debug(f"Stream processing source: {source}")
                        
                        # Use pipeline streaming mode
                        self.pipeline.run_streaming(
                            source=source,
                            target='database',
                            topic=f"stream_{source}",
                            group_id=f"etl_stream_{source}"
                        )
                        
                    except Exception as e:
                        logger.error(f"Stream processing failed for {source}: {e}")
                        # Continue with other sources
                        continue
                
                # Wait before next streaming cycle
                time.sleep(60)  # Check every minute
                
        except Exception as e:
            logger.error(f"Streaming processing failed: {e}")
            raise
    
    def generate_daily_report(self, results: Dict[str, Any]) -> str:
        """Generate a human-readable daily processing report"""
        report = []
        report.append("=" * 60)
        report.append("DAILY ETL PROCESSING REPORT")
        report.append("=" * 60)
        report.append(f"Date: {results['date']}")
        report.append(f"Overall Status: {results['overall_status']}")
        report.append(f"Start Time: {results['start_time']}")
        report.append(f"End Time: {results['end_time']}")
        report.append(f"Total Records: {results['total_records']:,}")
        report.append(f"Successful Sources: {results['successful_sources']}")
        report.append(f"Failed Sources: {results['failed_sources']}")
        report.append("-" * 60)
        
        for source_result in results['sources_processed']:
            status_icon = "✓" if source_result['status'] == 'success' else "✗"
            report.append(f"{status_icon} {source_result['source']}: "
                         f"{source_result['records_processed']:,} records - "
                         f"{source_result['status']}")
            
            if source_result['error']:
                report.append(f"  Error: {source_result['error']}")
        
        report.append("=" * 60)
        
        return "\n".join(report)


def main():
    """Main entry point for daily processing job"""
    parser = argparse.ArgumentParser(description='ETL Pipeline Daily Processing Job')
    parser.add_argument('--config', '-c', default='config/prod.yaml', 
                       help='Configuration file path')
    parser.add_argument('--date', '-d', help='Date to process (YYYY-MM-DD)')
    parser.add_argument('--yesterday', '-y', action='store_true', 
                       help='Process yesterday\'s data')
    parser.add_argument('--date-range', nargs=2, metavar=('START', 'END'),
                       help='Process date range (YYYY-MM-DD YYYY-MM-DD)')
    parser.add_argument('--streaming', '-s', action='store_true',
                       help='Run in streaming mode')
    parser.add_argument('--sources', nargs='+', help='Specific sources to process')
    parser.add_argument('--verbose', '-v', action='store_true', 
                       help='Enable verbose logging')
    
    args = parser.parse_args()
    
    # Setup logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    setup_logging(level=log_level)
    
    try:
        # Load configuration
        config = load_config(args.config)
        logger.info(f"Loaded configuration from {args.config}")
        
        # Create and initialize job
        job = DailyProcessingJob(config)
        
        if not job.initialize():
            logger.error("Failed to initialize job")
            sys.exit(1)
        
        # Run based on arguments
        if args.streaming:
            logger.info("Starting streaming processing")
            job.run_streaming(args.sources)
            
        elif args.date_range:
            start_date = datetime.strptime(args.date_range[0], '%Y-%m-%d')
            end_date = datetime.strptime(args.date_range[1], '%Y-%m-%d')
            logger.info(f"Processing date range: {start_date} to {end_date}")
            results = job.process_date_range(start_date, end_date)
            
            for result in results:
                report = job.generate_daily_report(result)
                print(report)
                
        elif args.date:
            target_date = datetime.strptime(args.date, '%Y-%m-%d')
            results = job.process_date(target_date, args.sources)
            report = job.generate_daily_report(results)
            print(report)
            
        elif args.yesterday:
            results = job.process_yesterday()
            report = job.generate_daily_report(results)
            print(report)
            
        else:
            # Default: process yesterday
            results = job.process_yesterday()
            report = job.generate_daily_report(results)
            print(report)
        
        logger.info("Daily processing job completed successfully")
        
    except KeyboardInterrupt:
        logger.info("Job interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Job failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
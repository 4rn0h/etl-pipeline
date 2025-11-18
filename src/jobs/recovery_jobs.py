#!/usr/bin/env python3

import logging
import sys
import os
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
import argparse
import time
from threading import Lock
import json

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

class RecoveryJobs:
    """Recovery and maintenance jobs for the ETL pipeline"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.pipeline = ETLPipeline(config)
        self.extractor = DataExtractor(config)
        self.loader = DataLoader(config)
        self.s3_connector = S3Connector(config.get('aws', {}))
        self.s3_manager = S3DataManager(self.s3_connector, config.get('aws', {}))
        self.db_connector = DatabaseConnector(config.get('database_url'))
        self._lock = Lock()
        
        # Recovery configuration
        self.recovery_config = config.get('recovery', {})
        self.max_retries = self.recovery_config.get('max_retries', 3)
        self.retry_delay = self.recovery_config.get('retry_delay', 60)
    
    def recover_failed_date(self, target_date: datetime, source: str = None) -> Dict[str, Any]:
        """
        Recover processing for a failed date
        
        Args:
            target_date: Date to recover
            source: Specific source to recover (None for all sources)
        
        Returns:
            Recovery results
        """
        results = {
            'recovery_type': 'failed_date',
            'date': target_date.isoformat(),
            'source': source,
            'status': 'unknown',
            'recovered_records': 0,
            'retry_attempts': 0,
            'start_time': datetime.now().isoformat(),
            'end_time': None,
            'errors': []
        }
        
        try:
            logger.info(f"Starting recovery for date: {target_date.strftime('%Y-%m-%d')}")
            
            # Check if data already exists for this date
            existing_count = self._check_existing_data(target_date, source)
            if existing_count > 0:
                logger.info(f"Found {existing_count} existing records for {target_date}, skipping recovery")
                results['status'] = 'skipped'
                results['recovered_records'] = existing_count
                return results
            
            # Attempt recovery with retries
            for attempt in range(self.max_retries):
                results['retry_attempts'] = attempt + 1
                
                try:
                    logger.info(f"Recovery attempt {attempt + 1}/{self.max_retries}")
                    
                    # Use daily processing for recovery
                    from .daily_processing import DailyProcessingJob
                    recovery_job = DailyProcessingJob(self.config)
                    
                    processing_results = recovery_job.process_date(target_date, [source] if source else None)
                    
                    if processing_results['overall_status'] in ['success', 'partial']:
                        results['status'] = 'success'
                        results['recovered_records'] = processing_results['total_records']
                        logger.info(f"Recovery successful: {results['recovered_records']} records recovered")
                        break
                    else:
                        raise Exception("Daily processing failed during recovery")
                        
                except Exception as e:
                    error_msg = f"Attempt {attempt + 1} failed: {str(e)}"
                    results['errors'].append(error_msg)
                    logger.error(error_msg)
                    
                    if attempt < self.max_retries - 1:
                        logger.info(f"Waiting {self.retry_delay} seconds before retry...")
                        time.sleep(self.retry_delay)
                    else:
                        results['status'] = 'failed'
                        logger.error(f"Recovery failed after {self.max_retries} attempts")
            
            return results
            
        except Exception as e:
            logger.error(f"Recovery failed: {e}")
            results['status'] = 'failed'
            results['errors'].append(str(e))
            return results
        finally:
            results['end_time'] = datetime.now().isoformat()
    
    def _check_existing_data(self, target_date: datetime, source: str = None) -> int:
        """Check if data already exists for the given date"""
        try:
            self.db_connector.connect()
            
            query = """
                SELECT COUNT(*) as record_count 
                FROM processed_events 
                WHERE DATE(processed_at) = %s
            """
            params = [target_date.date()]
            
            if source:
                query += " AND event_type = %s"
                params.append(source)
            
            result = self.db_connector.execute_query(query, tuple(params))
            count = result[0]['record_count'] if result else 0
            
            return count
            
        except Exception as e:
            logger.error(f"Failed to check existing data: {e}")
            return 0
        finally:
            self.db_connector.close()
    
    def reprocess_date_range(self, start_date: datetime, end_date: datetime, 
                           source: str = None) -> List[Dict[str, Any]]:
        """
        Reprocess data for a date range (useful for schema changes or bug fixes)
        """
        results = []
        current_date = start_date
        
        logger.info(f"Starting reprocessing from {start_date} to {end_date}")
        
        while current_date <= end_date:
            try:
                # First, delete existing data for this date
                deleted_count = self._delete_date_data(current_date, source)
                logger.info(f"Deleted {deleted_count} records for {current_date}")
                
                # Then reprocess
                recovery_result = self.recover_failed_date(current_date, source)
                results.append(recovery_result)
                
                # Log progress
                if recovery_result['status'] == 'success':
                    logger.info(f"Successfully reprocessed {current_date}: "
                               f"{recovery_result['recovered_records']} records")
                else:
                    logger.error(f"Failed to reprocess {current_date}")
                
            except Exception as e:
                logger.error(f"Reprocessing failed for {current_date}: {e}")
                results.append({
                    'date': current_date.isoformat(),
                    'status': 'failed',
                    'error': str(e)
                })
            
            current_date += timedelta(days=1)
        
        return results
    
    def _delete_date_data(self, target_date: datetime, source: str = None) -> int:
        """Delete data for a specific date (for reprocessing)"""
        try:
            self.db_connector.connect()
            
            query = "DELETE FROM processed_events WHERE DATE(processed_at) = %s"
            params = [target_date.date()]
            
            if source:
                query += " AND event_type = %s"
                params.append(source)
            
            # Get count before deletion for reporting
            count_query = "SELECT COUNT(*) as count FROM processed_events WHERE DATE(processed_at) = %s"
            if source:
                count_query += " AND event_type = %s"
            
            count_result = self.db_connector.execute_query(count_query, tuple(params))
            records_to_delete = count_result[0]['count'] if count_result else 0
            
            if records_to_delete > 0:
                self.db_connector.execute_query(query, tuple(params))
                logger.info(f"Deleted {records_to_delete} records for {target_date}")
            
            return records_to_delete
            
        except Exception as e:
            logger.error(f"Failed to delete data for {target_date}: {e}")
            raise
        finally:
            self.db_connector.close()
    
    def recover_from_s3_backup(self, backup_date: datetime, target_date: datetime = None) -> Dict[str, Any]:
        """
        Recover data from S3 backup
        """
        target_date = target_date or backup_date
        results = {
            'recovery_type': 's3_backup',
            'backup_date': backup_date.isoformat(),
            'target_date': target_date.isoformat(),
            'status': 'unknown',
            'recovered_files': 0,
            'recovered_records': 0,
            'start_time': datetime.now().isoformat(),
            'end_time': None,
            'errors': []
        }
        
        try:
            logger.info(f"Recovering from S3 backup for {backup_date}")
            
            # List backup files
            backup_files = self.s3_connector.list_objects(
                self.s3_manager.archive_bucket,
                f"backup/{backup_date.strftime('%Y/%m/%d')}/"
            )
            
            if not backup_files:
                results['status'] = 'no_backup_found'
                logger.warning(f"No backup files found for {backup_date}")
                return results
            
            total_records = 0
            successful_files = 0
            
            for file_info in backup_files:
                try:
                    # Read backup file
                    data = self.s3_connector.read_json_file(
                        self.s3_manager.archive_bucket,
                        file_info['key']
                    )
                    
                    # Update timestamps to current processing time
                    for record in data:
                        record['processed_at'] = datetime.now().isoformat()
                        record['recovered_from_backup'] = True
                        record['backup_date'] = backup_date.isoformat()
                    
                    # Load to database
                    success = self.loader.load_to_database(data)
                    
                    if success:
                        successful_files += 1
                        total_records += len(data)
                        logger.info(f"Recovered {len(data)} records from {file_info['key']}")
                    else:
                        results['errors'].append(f"Failed to load backup file: {file_info['key']}")
                        
                except Exception as e:
                    error_msg = f"Failed to process backup file {file_info['key']}: {str(e)}"
                    results['errors'].append(error_msg)
                    logger.error(error_msg)
            
            results['recovered_files'] = successful_files
            results['recovered_records'] = total_records
            results['status'] = 'success' if successful_files > 0 else 'partial'
            
            logger.info(f"S3 backup recovery completed: {successful_files} files, {total_records} records")
            
            return results
            
        except Exception as e:
            logger.error(f"S3 backup recovery failed: {e}")
            results['status'] = 'failed'
            results['errors'].append(str(e))
            return results
        finally:
            results['end_time'] = datetime.now().isoformat()
    
    def fix_data_quality_issues(self, start_date: datetime, end_date: datetime, 
                              quality_rules: Dict[str, Any]) -> Dict[str, Any]:
        """
        Fix data quality issues for a date range
        """
        results = {
            'operation': 'data_quality_fix',
            'date_range': f"{start_date} to {end_date}",
            'records_checked': 0,
            'records_fixed': 0,
            'issues_found': 0,
            'start_time': datetime.now().isoformat(),
            'end_time': None,
            'errors': []
        }
        
        try:
            logger.info(f"Running data quality fixes from {start_date} to {end_date}")
            
            current_date = start_date
            transformer = DataTransformer(self.config)
            transformer.set_quality_rules(quality_rules)
            
            while current_date <= end_date:
                try:
                    # Get records for the date
                    records = self._get_records_for_date(current_date)
                    results['records_checked'] += len(records)
                    
                    if not records:
                        current_date += timedelta(days=1)
                        continue
                    
                    # Transform records to fix quality issues
                    fixed_records = transformer.transform_batch(records)
                    
                    # Count fixed records
                    fixed_count = 0
                    for original, fixed in zip(records, fixed_records):
                        if original != fixed:
                            fixed_count += 1
                    
                    # Update fixed records in database
                    if fixed_count > 0:
                        self._update_records(fixed_records)
                        results['records_fixed'] += fixed_count
                        results['issues_found'] += fixed_count
                        
                        logger.info(f"Fixed {fixed_count} records for {current_date}")
                    
                except Exception as e:
                    error_msg = f"Failed to fix data for {current_date}: {str(e)}"
                    results['errors'].append(error_msg)
                    logger.error(error_msg)
                
                current_date += timedelta(days=1)
            
            results['status'] = 'success' if results['errors'] == 0 else 'partial'
            logger.info(f"Data quality fixes completed: {results['records_fixed']} records fixed")
            
            return results
            
        except Exception as e:
            logger.error(f"Data quality fix operation failed: {e}")
            results['status'] = 'failed'
            results['errors'].append(str(e))
            return results
        finally:
            results['end_time'] = datetime.now().isoformat()
    
    def _get_records_for_date(self, target_date: datetime) -> List[Dict]:
        """Get records for a specific date from database"""
        try:
            self.db_connector.connect()
            
            query = """
                SELECT * FROM processed_events 
                WHERE DATE(processed_at) = %s
                ORDER BY processed_at
            """
            
            result = self.db_connector.execute_query(query, (target_date.date(),))
            return [dict(row) for row in result]
            
        except Exception as e:
            logger.error(f"Failed to get records for {target_date}: {e}")
            return []
        finally:
            self.db_connector.close()
    
    def _update_records(self, records: List[Dict]):
        """Update records in database"""
        if not records:
            return
        
        try:
            self.db_connector.connect()
            
            for record in records:
                # Build UPDATE query
                fields = [f"{k} = %s" for k in record.keys() if k != 'event_id']
                query = f"""
                    UPDATE processed_events 
                    SET {', '.join(fields)}
                    WHERE event_id = %s
                """
                
                values = [record[k] for k in record.keys() if k != 'event_id']
                values.append(record['event_id'])
                
                self.db_connector.execute_query(query, tuple(values))
            
            logger.info(f"Updated {len(records)} records in database")
            
        except Exception as e:
            logger.error(f"Failed to update records: {e}")
            raise
        finally:
            self.db_connector.close()
    
    def create_backup(self, target_date: datetime = None) -> Dict[str, Any]:
        """
        Create a backup of processed data
        """
        target_date = target_date or datetime.now() - timedelta(days=1)
        results = {
            'operation': 'backup',
            'backup_date': target_date.isoformat(),
            'status': 'unknown',
            'records_backed_up': 0,
            'backup_files': [],
            'start_time': datetime.now().isoformat(),
            'end_time': None
        }
        
        try:
            logger.info(f"Creating backup for {target_date}")
            
            # Get records for backup
            records = self._get_records_for_date(target_date)
            
            if not records:
                results['status'] = 'no_data'
                logger.warning(f"No data found for backup date {target_date}")
                return results
            
            # Store backup in S3
            backup_key = f"backup/{target_date.strftime('%Y/%m/%d')}/processed_events_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            
            success = self.s3_connector.write_json_file(
                self.s3_manager.archive_bucket,
                backup_key,
                records,
                compress=True
            )
            
            if success:
                results['status'] = 'success'
                results['records_backed_up'] = len(records)
                results['backup_files'].append(backup_key)
                logger.info(f"Backup created: {len(records)} records to {backup_key}")
            else:
                results['status'] = 'failed'
                logger.error("Failed to create backup")
            
            return results
            
        except Exception as e:
            logger.error(f"Backup creation failed: {e}")
            results['status'] = 'failed'
            return results
        finally:
            results['end_time'] = datetime.now().isoformat()
    
    def run_scheduled_recovery_checks(self):
        """Run scheduled recovery checks for recent dates"""
        logger.info("Running scheduled recovery checks")
        
        # Check last 3 days for processing gaps
        end_date = datetime.now() - timedelta(days=1)
        start_date = end_date - timedelta(days=2)
        
        current_date = start_date
        recovery_needed = []
        
        while current_date <= end_date:
            record_count = self._check_existing_data(current_date)
            
            if record_count == 0:
                recovery_needed.append(current_date)
                logger.warning(f"No data found for {current_date}, recovery needed")
            else:
                logger.info(f"Data verified for {current_date}: {record_count} records")
            
            current_date += timedelta(days=1)
        
        # Automatically recover missing dates
        for date in recovery_needed:
            logger.info(f"Automatically recovering data for {date}")
            self.recover_failed_date(date)
        
        return recovery_needed


def main():
    """Main entry point for recovery jobs"""
    parser = argparse.ArgumentParser(description='ETL Pipeline Recovery Jobs')
    parser.add_argument('--config', '-c', default='config/prod.yaml', 
                       help='Configuration file path')
    parser.add_argument('--recover-date', help='Recover specific date (YYYY-MM-DD)')
    parser.add_argument('--recover-date-range', nargs=2, metavar=('START', 'END'),
                       help='Recover date range (YYYY-MM-DD YYYY-MM-DD)')
    parser.add_argument('--reprocess-date-range', nargs=2, metavar=('START', 'END'),
                       help='Reprocess date range (YYYY-MM-DD YYYY-MM-DD)')
    parser.add_argument('--recover-from-backup', help='Recover from backup date (YYYY-MM-DD)')
    parser.add_argument('--target-date', help='Target date for backup recovery (YYYY-MM-DD)')
    parser.add_argument('--create-backup', help='Create backup for date (YYYY-MM-DD)')
    parser.add_argument('--scheduled-check', action='store_true',
                       help='Run scheduled recovery checks')
    parser.add_argument('--fix-quality', nargs=2, metavar=('START', 'END'),
                       help='Fix data quality issues for date range')
    parser.add_argument('--source', help='Specific data source to recover')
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
        
        # Create recovery jobs instance
        recovery = RecoveryJobs(config)
        
        # Execute requested operation
        if args.recover_date:
            target_date = datetime.strptime(args.recover_date, '%Y-%m-%d')
            result = recovery.recover_failed_date(target_date, args.source)
            print(json.dumps(result, indent=2))
            
        elif args.recover_date_range:
            start_date = datetime.strptime(args.recover_date_range[0], '%Y-%m-%d')
            end_date = datetime.strptime(args.recover_date_range[1], '%Y-%m-%d')
            results = recovery.recover_failed_date(start_date, end_date)
            for result in results:
                print(json.dumps(result, indent=2))
                
        elif args.reprocess_date_range:
            start_date = datetime.strptime(args.reprocess_date_range[0], '%Y-%m-%d')
            end_date = datetime.strptime(args.reprocess_date_range[1], '%Y-%m-%d')
            results = recovery.reprocess_date_range(start_date, end_date, args.source)
            for result in results:
                print(json.dumps(result, indent=2))
                
        elif args.recover_from_backup:
            backup_date = datetime.strptime(args.recover_from_backup, '%Y-%m-%d')
            target_date = datetime.strptime(args.target_date, '%Y-%m-%d') if args.target_date else None
            result = recovery.recover_from_s3_backup(backup_date, target_date)
            print(json.dumps(result, indent=2))
            
        elif args.create_backup:
            backup_date = datetime.strptime(args.create_backup, '%Y-%m-%d')
            result = recovery.create_backup(backup_date)
            print(json.dumps(result, indent=2))
            
        elif args.fix_quality:
            start_date = datetime.strptime(args.fix_quality[0], '%Y-%m-%d')
            end_date = datetime.strptime(args.fix_quality[1], '%Y-%m-%d')
            quality_rules = config.get('quality_rules', {})
            result = recovery.fix_data_quality_issues(start_date, end_date, quality_rules)
            print(json.dumps(result, indent=2))
            
        elif args.scheduled_check:
            recovery_needed = recovery.run_scheduled_recovery_checks()
            if recovery_needed:
                print(f"Recovery completed for {len(recovery_needed)} dates")
            else:
                print("No recovery needed - all dates have data")
                
        else:
            parser.print_help()
        
        logger.info("Recovery jobs completed successfully")
        
    except Exception as e:
        logger.error(f"Recovery jobs failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
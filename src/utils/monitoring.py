import time
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
from threading import Lock
import psutil
import platform
from prometheus_client import Counter, Histogram, Gauge, generate_latest, REGISTRY, start_http_server
from prometheus_client.core import GaugeMetricFamily, CounterMetricFamily, REGISTRY
import requests
import json

logger = logging.getLogger(__name__)

class PipelineMonitor:
    """Monitoring and metrics collection for ETL pipeline"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.monitoring_config = config.get('monitoring', {})
        
        # Metrics
        self.pipeline_runs = Counter('etl_pipeline_runs_total', 'Total pipeline runs', ['status'])
        self.pipeline_duration = Histogram('etl_pipeline_duration_seconds', 'Pipeline processing time')
        self.records_processed = Counter('etl_records_processed_total', 'Total records processed', ['operation'])
        self.errors_total = Counter('etl_errors_total', 'Total errors', ['component', 'type'])
        self.batch_size = Histogram('etl_batch_size', 'Batch size distribution')
        self.processing_rate = Gauge('etl_processing_rate', 'Records processed per second')
        
        # System metrics
        self.memory_usage = Gauge('etl_memory_usage_bytes', 'Memory usage in bytes')
        self.cpu_usage = Gauge('etl_cpu_usage_percent', 'CPU usage percentage')
        self.disk_usage = Gauge('etl_disk_usage_bytes', 'Disk usage in bytes')
        
        # Pipeline state
        self.current_batch_size = Gauge('etl_current_batch_size', 'Current batch size being processed')
        self.active_workers = Gauge('etl_active_workers', 'Number of active workers')
        self.queue_size = Gauge('etl_queue_size', 'Number of items in processing queue')
        
        self._lock = Lock()
        self._start_time = None
        self._last_update = None
        self._records_processed_since_start = 0
        
        # Start metrics server if enabled
        if self.monitoring_config.get('enable_metrics_server', True):
            self._start_metrics_server()
    
    def _start_metrics_server(self):
        """Start Prometheus metrics server"""
        port = self.monitoring_config.get('prometheus_port', 9090)
        try:
            start_http_server(port)
            logger.info(f"Metrics server started on port {port}")
        except Exception as e:
            logger.warning(f"Failed to start metrics server: {e}")
    
    def start_pipeline_run(self, date: datetime):
        """Record pipeline run start"""
        self._start_time = time.time()
        self._last_update = self._start_time
        self._records_processed_since_start = 0
        
        logger.info(f"Starting pipeline run for {date}")
    
    def record_extraction_metrics(self, record_count: int, source: str = 'unknown'):
        """Record extraction metrics"""
        with self._lock:
            self.records_processed.labels(operation='extraction').inc(record_count)
            self.batch_size.observe(record_count)
            self._update_processing_rate(record_count)
            
        logger.info(f"Extraction metrics: {record_count} records from {source}")
    
    def record_transformation_metrics(self, record_count: int):
        """Record transformation metrics"""
        with self._lock:
            self.records_processed.labels(operation='transformation').inc(record_count)
            self._update_processing_rate(record_count)
            
        logger.debug(f"Transformation metrics: {record_count} records")
    
    def record_loading_metrics(self, success: bool, record_count: int = 0, target: str = 'unknown'):
        """Record loading metrics"""
        with self._lock:
            if success:
                self.records_processed.labels(operation='loading').inc(record_count)
                self._update_processing_rate(record_count)
                logger.info(f"Loading metrics: {record_count} records to {target}")
            else:
                self.errors_total.labels(component='loader', type='loading').inc()
                logger.error(f"Loading failed for target: {target}")
    
    def record_failure(self, error: str, component: str = 'pipeline', error_type: str = 'unknown'):
        """Record failure metrics"""
        with self._lock:
            self.errors_total.labels(component=component, type=error_type).inc()
            self.pipeline_runs.labels(status='failed').inc()
            
        logger.error(f"Failure recorded: {error} in {component}")
    
    def complete_pipeline_run(self, success: bool):
        """Complete pipeline run and record final metrics"""
        if self._start_time is None:
            logger.warning("Pipeline run completed without start time")
            return
        
        duration = time.time() - self._start_time
        
        with self._lock:
            if success:
                self.pipeline_runs.labels(status='success').inc()
                self.pipeline_duration.observe(duration)
                logger.info(f"Pipeline run completed successfully in {duration:.2f}s")
            else:
                self.pipeline_runs.labels(status='failed').inc()
                logger.error(f"Pipeline run failed after {duration:.2f}s")
        
        # Reset
        self._start_time = None
        self._last_update = None
    
    def _update_processing_rate(self, record_count: int):
        """Update processing rate metrics"""
        current_time = time.time()
        self._records_processed_since_start += record_count
        
        if self._last_update and current_time > self._last_update:
            time_diff = current_time - self._last_update
            rate = record_count / time_diff if time_diff > 0 else 0
            self.processing_rate.set(rate)
        
        self._last_update = current_time
    
    def update_system_metrics(self):
        """Update system resource metrics"""
        try:
            # Memory usage
            memory = psutil.virtual_memory()
            self.memory_usage.set(memory.used)
            
            # CPU usage
            cpu_percent = psutil.cpu_percent(interval=1)
            self.cpu_usage.set(cpu_percent)
            
            # Disk usage (for current working directory)
            disk = psutil.disk_usage('.')
            self.disk_usage.set(disk.used)
            
        except Exception as e:
            logger.warning(f"Failed to update system metrics: {e}")
    
    def record_batch_metrics(self, batch_size: int, processing_time: float, operation: str):
        """Record batch processing metrics"""
        with self._lock:
            self.current_batch_size.set(batch_size)
            
            # Create operation-specific metrics
            batch_duration = Histogram(f'etl_{operation}_batch_duration_seconds', 
                                     f'{operation.title()} batch processing time')
            batch_duration.observe(processing_time)
            
        logger.debug(f"Batch metrics: {batch_size} records, {processing_time:.2f}s for {operation}")
    
    def record_worker_metrics(self, active_workers: int, queue_size: int = 0):
        """Record worker and queue metrics"""
        with self._lock:
            self.active_workers.set(active_workers)
            self.queue_size.set(queue_size)
    
    def get_metrics_summary(self) -> Dict[str, Any]:
        """Get current metrics summary"""
        return {
            'pipeline_runs_total': {
                'success': self._get_metric_value('etl_pipeline_runs_total', {'status': 'success'}),
                'failed': self._get_metric_value('etl_pipeline_runs_total', {'status': 'failed'})
            },
            'records_processed_total': {
                'extraction': self._get_metric_value('etl_records_processed_total', {'operation': 'extraction'}),
                'transformation': self._get_metric_value('etl_records_processed_total', {'operation': 'transformation'}),
                'loading': self._get_metric_value('etl_records_processed_total', {'operation': 'loading'})
            },
            'current_processing_rate': self._get_metric_value('etl_processing_rate'),
            'system': {
                'memory_usage_bytes': self._get_metric_value('etl_memory_usage_bytes'),
                'cpu_usage_percent': self._get_metric_value('etl_cpu_usage_percent'),
                'disk_usage_bytes': self._get_metric_value('etl_disk_usage_bytes')
            }
        }
    
    def _get_metric_value(self, metric_name: str, labels: Dict[str, str] = None):
        """Get current value of a metric"""
        try:
            metric = REGISTRY._names_to_collectors.get(metric_name)
            if metric:
                if hasattr(metric, '_metrics'):
                    if labels:
                        key = tuple(labels.items())
                        return metric._metrics[key]._value if key in metric._metrics else 0
                    else:
                        return metric._value if hasattr(metric, '_value') else 0
            return 0
        except Exception as e:
            logger.warning(f"Failed to get metric value for {metric_name}: {e}")
            return 0
    
    def health_check(self) -> Dict[str, Any]:
        """Perform health check of the pipeline"""
        health_status = {
            'status': 'healthy',
            'timestamp': datetime.utcnow().isoformat(),
            'components': {},
            'metrics': self.get_metrics_summary()
        }
        
        try:
            # Check database connection
            from src.connectors.database import DatabaseConnector
            db_connector = DatabaseConnector(self.config.get('database_url'))
            db_connector.connect()
            db_connector.close()
            health_status['components']['database'] = 'healthy'
        except Exception as e:
            health_status['components']['database'] = f'unhealthy: {str(e)}'
            health_status['status'] = 'unhealthy'
        
        try:
            # Check S3 connection
            from src.connectors.s3_connector import S3Connector
            s3_connector = S3Connector(self.config.get('aws', {}))
            s3_connector.list_buckets()
            health_status['components']['s3'] = 'healthy'
        except Exception as e:
            health_status['components']['s3'] = f'unhealthy: {str(e)}'
            health_status['status'] = 'unhealthy'
        
        try:
            # Check Kafka connection
            from src.connectors.kafka_connector import KafkaConnector
            kafka_connector = KafkaConnector(self.config.get('kafka', {}))
            kafka_connector.create_producer()
            kafka_connector.close()
            health_status['components']['kafka'] = 'healthy'
        except Exception as e:
            health_status['components']['kafka'] = f'unhealthy: {str(e)}'
            health_status['status'] = 'unhealthy'
        
        # Update system metrics
        self.update_system_metrics()
        
        return health_status


class AlertManager:
    """Alert management for ETL pipeline"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.alert_config = config.get('alerts', {})
        self.monitor = PipelineMonitor(config)
        
    def check_alerts(self) -> List[Dict[str, Any]]:
        """Check all configured alerts"""
        alerts = []
        
        # Check error rate alert
        if self._check_error_rate_alert():
            alerts.append({
                'type': 'error_rate_high',
                'severity': 'critical',
                'message': 'Error rate exceeds threshold',
                'timestamp': datetime.utcnow().isoformat()
            })
        
        # Check processing rate alert
        if self._check_processing_rate_alert():
            alerts.append({
                'type': 'processing_rate_low',
                'severity': 'warning',
                'message': 'Processing rate below threshold',
                'timestamp': datetime.utcnow().isoformat()
            })
        
        # Check memory usage alert
        if self._check_memory_alert():
            alerts.append({
                'type': 'memory_usage_high',
                'severity': 'warning',
                'message': 'Memory usage exceeds threshold',
                'timestamp': datetime.utcnow().isoformat()
            })
        
        return alerts
    
    def _check_error_rate_alert(self) -> bool:
        """Check if error rate exceeds threshold"""
        threshold = self.alert_config.get('error_rate_threshold', 0.05)  # 5%
        
        metrics = self.monitor.get_metrics_summary()
        total_runs = (metrics['pipeline_runs_total']['success'] + 
                     metrics['pipeline_runs_total']['failed'])
        
        if total_runs == 0:
            return False
        
        error_rate = metrics['pipeline_runs_total']['failed'] / total_runs
        return error_rate > threshold
    
    def _check_processing_rate_alert(self) -> bool:
        """Check if processing rate is below threshold"""
        threshold = self.alert_config.get('processing_rate_threshold', 100)  # records/second
        
        metrics = self.monitor.get_metrics_summary()
        current_rate = metrics['current_processing_rate']
        
        return current_rate < threshold
    
    def _check_memory_alert(self) -> bool:
        """Check if memory usage exceeds threshold"""
        threshold = self.alert_config.get('memory_usage_threshold', 0.8)  # 80%
        
        self.monitor.update_system_metrics()
        metrics = self.monitor.get_metrics_summary()
        
        # This would need actual memory usage percentage calculation
        # For now, return False as we don't have total memory in metrics
        return False


class CustomCollector:
    """Custom Prometheus metrics collector for ETL pipeline"""
    
    def __init__(self, monitor: PipelineMonitor):
        self.monitor = monitor
    
    def collect(self):
        """Collect custom metrics"""
        # Pipeline success rate
        metrics = self.monitor.get_metrics_summary()
        
        success_rate = GaugeMetricFamily(
            'etl_pipeline_success_rate',
            'Pipeline success rate',
            value=self._calculate_success_rate(metrics)
        )
        yield success_rate
        
        # Average processing rate
        avg_rate = GaugeMetricFamily(
            'etl_avg_processing_rate',
            'Average processing rate',
            value=self._calculate_avg_processing_rate(metrics)
        )
        yield avg_rate
        
        # Uptime
        uptime = GaugeMetricFamily(
            'etl_uptime_seconds',
            'Pipeline uptime in seconds',
            value=time.time() - psutil.boot_time()
        )
        yield uptime
    
    def _calculate_success_rate(self, metrics: Dict[str, Any]) -> float:
        """Calculate pipeline success rate"""
        success = metrics['pipeline_runs_total']['success']
        failed = metrics['pipeline_runs_total']['failed']
        total = success + failed
        
        return success / total if total > 0 else 1.0
    
    def _calculate_avg_processing_rate(self, metrics: Dict[str, Any]) -> float:
        """Calculate average processing rate"""
        total_records = (metrics['records_processed_total']['extraction'] +
                        metrics['records_processed_total']['transformation'] +
                        metrics['records_processed_total']['loading'])
        
        # This is a simplified calculation - in reality, you'd track time too
        return total_records / 3600  # records per hour (simplified)


# Register custom collector
monitor = PipelineMonitor({})  # Will be properly initialized later
REGISTRY.register(CustomCollector(monitor))
import logging
import logging.config
import os
import sys
from typing import Dict, Any, Optional
import json
from datetime import datetime
import structlog
from pythonjsonlogger import jsonlogger

class StructuredLogger:
    """Structured logging configuration for ETL pipeline"""
    
    def __init__(self):
        self._configured = False
    
    def setup_logging(self, config: Dict[str, Any] = None, level: str = None):
        """Setup structured logging with both console and file handlers"""
        if self._configured:
            return
        
        log_config = config or {}
        log_level = level or log_config.get('level', 'INFO')
        log_file = log_config.get('file', 'logs/etl_pipeline.log')
        log_format = log_config.get('format', '%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        
        # Create logs directory if it doesn't exist
        os.makedirs(os.path.dirname(log_file), exist_ok=True)
        
        # Configure structlog
        structlog.configure(
            processors=[
                structlog.stdlib.filter_by_level,
                structlog.stdlib.add_logger_name,
                structlog.stdlib.add_log_level,
                structlog.stdlib.PositionalArgumentsFormatter(),
                structlog.processors.TimeStamper(fmt="iso"),
                structlog.processors.StackInfoRenderer(),
                structlog.processors.format_exc_info,
                structlog.processors.UnicodeDecoder(),
                structlog.processors.JSONRenderer()
            ],
            context_class=dict,
            logger_factory=structlog.stdlib.LoggerFactory(),
            wrapper_class=structlog.stdlib.BoundLogger,
            cache_logger_on_first_use=True,
        )
        
        # Standard logging configuration
        logging_config = {
            'version': 1,
            'disable_existing_loggers': False,
            'formatters': {
                'standard': {
                    'format': log_format
                },
                'json': {
                    '()': jsonlogger.JsonFormatter,
                    'fmt': '%(asctime)s %(name)s %(levelname)s %(message)s'
                },
                'detailed': {
                    'format': '%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s'
                }
            },
            'handlers': {
                'console': {
                    'level': log_level,
                    'class': 'logging.StreamHandler',
                    'formatter': 'standard',
                    'stream': sys.stdout
                },
                'file': {
                    'level': log_level,
                    'class': 'logging.handlers.RotatingFileHandler',
                    'formatter': 'detailed',
                    'filename': log_file,
                    'maxBytes': 10485760,  # 10MB
                    'backupCount': 5,
                    'encoding': 'utf8'
                },
                'json_file': {
                    'level': log_level,
                    'class': 'logging.handlers.RotatingFileHandler',
                    'formatter': 'json',
                    'filename': f"{log_file}.json",
                    'maxBytes': 10485760,  # 10MB
                    'backupCount': 5,
                    'encoding': 'utf8'
                }
            },
            'loggers': {
                '': {  # root logger
                    'handlers': ['console', 'file', 'json_file'],
                    'level': log_level,
                    'propagate': False
                },
                'src': {
                    'handlers': ['console', 'file', 'json_file'],
                    'level': log_level,
                    'propagate': False
                },
                'etl_pipeline': {
                    'handlers': ['console', 'file', 'json_file'],
                    'level': log_level,
                    'propagate': False
                },
                'kafka': {
                    'handlers': ['file', 'json_file'],
                    'level': 'WARNING',  # Reduce kafka noise
                    'propagate': False
                },
                'boto3': {
                    'handlers': ['file', 'json_file'],
                    'level': 'WARNING',  # Reduce boto3 noise
                    'propagate': False
                },
                'botocore': {
                    'handlers': ['file', 'json_file'],
                    'level': 'WARNING',  # Reduce botocore noise
                    'propagate': False
                },
                'urllib3': {
                    'handlers': ['file', 'json_file'],
                    'level': 'WARNING',  # Reduce urllib3 noise
                    'propagate': False
                }
            }
        }
        
        # Apply logging configuration
        logging.config.dictConfig(logging_config)
        
        self._configured = True
        
        # Log startup message
        logger = get_logger(__name__)
        logger.info("Logging configured successfully", 
                   level=log_level, 
                   file=log_file,
                   environment=os.getenv('ENVIRONMENT', 'development'))


def get_logger(name: str) -> structlog.BoundLogger:
    """Get a structured logger instance"""
    return structlog.get_logger(name)


def setup_logging(level: str = None, config: Dict[str, Any] = None):
    """Convenience function to setup logging"""
    logger_setup = StructuredLogger()
    logger_setup.setup_logging(config, level)


class PipelineLogger:
    """Enhanced logger with ETL pipeline specific functionality"""
    
    def __init__(self, name: str, component: str = None):
        self.logger = get_logger(name)
        self.component = component or name
        self.batch_id = None
    
    def set_batch_id(self, batch_id: str):
        """Set current batch ID for correlation"""
        self.batch_id = batch_id
    
    def info(self, message: str, **kwargs):
        """Log info message with pipeline context"""
        context = self._get_context(**kwargs)
        self.logger.info(message, **context)
    
    def error(self, message: str, **kwargs):
        """Log error message with pipeline context"""
        context = self._get_context(**kwargs)
        self.logger.error(message, **context)
    
    def warning(self, message: str, **kwargs):
        """Log warning message with pipeline context"""
        context = self._get_context(**kwargs)
        self.logger.warning(message, **context)
    
    def debug(self, message: str, **kwargs):
        """Log debug message with pipeline context"""
        context = self._get_context(**kwargs)
        self.logger.debug(message, **context)
    
    def _get_context(self, **kwargs) -> Dict[str, Any]:
        """Get logging context with pipeline information"""
        context = {
            'component': self.component,
            'timestamp': datetime.utcnow().isoformat(),
            **kwargs
        }
        
        if self.batch_id:
            context['batch_id'] = self.batch_id
        
        return context
    
    def log_extraction_start(self, source: str, date: str, **kwargs):
        """Log extraction process start"""
        self.info(f"Starting data extraction from {source}",
                 operation='extraction',
                 source=source,
                 date=date,
                 **kwargs)
    
    def log_extraction_complete(self, source: str, record_count: int, duration: float, **kwargs):
        """Log extraction process completion"""
        self.info(f"Extraction completed from {source}",
                 operation='extraction',
                 source=source,
                 record_count=record_count,
                 duration_seconds=duration,
                 status='success',
                 **kwargs)
    
    def log_extraction_failed(self, source: str, error: str, duration: float, **kwargs):
        """Log extraction process failure"""
        self.error(f"Extraction failed from {source}",
                  operation='extraction',
                  source=source,
                  error=error,
                  duration_seconds=duration,
                  status='failed',
                  **kwargs)
    
    def log_transformation_start(self, record_count: int, **kwargs):
        """Log transformation process start"""
        self.info("Starting data transformation",
                 operation='transformation',
                 input_record_count=record_count,
                 **kwargs)
    
    def log_transformation_complete(self, input_count: int, output_count: int, duration: float, **kwargs):
        """Log transformation process completion"""
        self.info("Transformation completed",
                 operation='transformation',
                 input_record_count=input_count,
                 output_record_count=output_count,
                 duration_seconds=duration,
                 status='success',
                 **kwargs)
    
    def log_loading_start(self, target: str, record_count: int, **kwargs):
        """Log loading process start"""
        self.info(f"Starting data loading to {target}",
                 operation='loading',
                 target=target,
                 record_count=record_count,
                 **kwargs)
    
    def log_loading_complete(self, target: str, record_count: int, duration: float, **kwargs):
        """Log loading process completion"""
        self.info(f"Loading completed to {target}",
                 operation='loading',
                 target=target,
                 record_count=record_count,
                 duration_seconds=duration,
                 status='success',
                 **kwargs)
    
    def log_pipeline_start(self, date: str, sources: list, **kwargs):
        """Log pipeline process start"""
        self.info("ETL pipeline started",
                 operation='pipeline',
                 date=date,
                 sources=sources,
                 **kwargs)
    
    def log_pipeline_complete(self, date: str, total_records: int, duration: float, **kwargs):
        """Log pipeline process completion"""
        self.info("ETL pipeline completed",
                 operation='pipeline',
                 date=date,
                 total_records=total_records,
                 duration_seconds=duration,
                 status='success',
                 **kwargs)
    
    def log_pipeline_failed(self, date: str, error: str, duration: float, **kwargs):
        """Log pipeline process failure"""
        self.error("ETL pipeline failed",
                  operation='pipeline',
                  date=date,
                  error=error,
                  duration_seconds=duration,
                  status='failed',
                  **kwargs)


# Initialize logging when module is imported
setup_logging()
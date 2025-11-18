import yaml
import os
import logging
from typing import Dict, Any, Optional
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

class ConfigManager:
    """Configuration manager for ETL pipeline"""
    
    def __init__(self, config_path: str = None):
        self.config_path = config_path
        self.config = {}
        self._loaded = False
        
    def load_config(self, config_path: str = None) -> Dict[str, Any]:
        """Load configuration from YAML file and environment variables"""
        if config_path:
            self.config_path = config_path
        
        if not self.config_path:
            raise ValueError("Configuration file path is required")
        
        try:
            # Load environment variables
            load_dotenv()
            
            # Load YAML configuration
            with open(self.config_path, 'r') as file:
                self.config = yaml.safe_load(file)
            
            # Override with environment variables
            self._override_with_env_vars()
            
            # Set default values
            self._set_defaults()
            
            # Validate configuration
            self._validate_config()
            
            self._loaded = True
            logger.info(f"Configuration loaded successfully from {self.config_path}")
            
            return self.config
            
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            raise
    
    def _override_with_env_vars(self):
        """Override configuration with environment variables"""
        # Database configuration
        if os.getenv('DATABASE_URL'):
            self.config['database_url'] = os.getenv('DATABASE_URL')
        
        # AWS configuration
        if os.getenv('AWS_ACCESS_KEY_ID'):
            self.config.setdefault('aws', {})['access_key_id'] = os.getenv('AWS_ACCESS_KEY_ID')
        if os.getenv('AWS_SECRET_ACCESS_KEY'):
            self.config.setdefault('aws', {})['secret_access_key'] = os.getenv('AWS_SECRET_ACCESS_KEY')
        if os.getenv('AWS_DEFAULT_REGION'):
            self.config.setdefault('aws', {})['region'] = os.getenv('AWS_DEFAULT_REGION')
        if os.getenv('S3_BUCKET'):
            self.config.setdefault('aws', {}).setdefault('s3', {})['raw_bucket'] = os.getenv('S3_BUCKET')
        
        # Kafka configuration
        if os.getenv('KAFKA_BOOTSTRAP_SERVERS'):
            self.config.setdefault('kafka', {})['bootstrap_servers'] = os.getenv('KAFKA_BOOTSTRAP_SERVERS').split(',')
        if os.getenv('KAFKA_TOPIC'):
            self.config.setdefault('kafka', {}).setdefault('topics', {})['raw_events'] = os.getenv('KAFKA_TOPIC')
        
        # Redis configuration
        if os.getenv('REDIS_URL'):
            self.config['redis_url'] = os.getenv('REDIS_URL')
        
        # Monitoring configuration
        if os.getenv('PROMETHEUS_PORT'):
            self.config.setdefault('monitoring', {})['prometheus_port'] = int(os.getenv('PROMETHEUS_PORT'))
        if os.getenv('GRAFANA_PORT'):
            self.config.setdefault('monitoring', {})['grafana_port'] = int(os.getenv('GRAFANA_PORT'))
        
        # Application settings
        if os.getenv('BATCH_SIZE'):
            self.config.setdefault('processing', {})['batch_size'] = int(os.getenv('BATCH_SIZE'))
        if os.getenv('MAX_WORKERS'):
            self.config.setdefault('processing', {})['max_workers'] = int(os.getenv('MAX_WORKERS'))
        if os.getenv('CHUNK_SIZE'):
            self.config.setdefault('processing', {})['chunk_size'] = os.getenv('CHUNK_SIZE')
        
        # Environment
        if os.getenv('ENVIRONMENT'):
            self.config['environment'] = os.getenv('ENVIRONMENT')
        
        # Logging
        if os.getenv('LOG_LEVEL'):
            self.config.setdefault('logging', {})['level'] = os.getenv('LOG_LEVEL')
    
    def _set_defaults(self):
        """Set default configuration values"""
        defaults = {
            'environment': 'development',
            'processing': {
                'batch_size': 10000,
                'max_workers': 4,
                'chunk_size': '100MB',
                'max_retries': 3,
                'retry_delay': 60
            },
            'logging': {
                'level': 'INFO',
                'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
                'file': 'logs/etl_pipeline.log'
            },
            'monitoring': {
                'prometheus_port': 9090,
                'metrics_path': '/metrics',
                'health_check_interval': 30
            },
            'recovery': {
                'max_retries': 3,
                'retry_delay': 60,
                'backup_retention_days': 30
            },
            'data_sources': {
                's3': {
                    'enabled': True,
                    'extract': {
                        'batch_size': 1000
                    }
                },
                'kafka': {
                    'enabled': True,
                    'extract': {
                        'batch_size': 1000,
                        'group_id': 'etl_consumer'
                    }
                }
            }
        }
        
        # Merge defaults with loaded config
        for section, default_values in defaults.items():
            if section not in self.config:
                self.config[section] = default_values
            elif isinstance(default_values, dict):
                for key, value in default_values.items():
                    if key not in self.config[section]:
                        self.config[section][key] = value
    
    def _validate_config(self):
        """Validate configuration for required settings"""
        required_sections = [
            'database_url',
            'aws.access_key_id',
            'aws.secret_access_key',
            'aws.region'
        ]
        
        errors = []
        for section_path in required_sections:
            keys = section_path.split('.')
            value = self.config
            for key in keys:
                if isinstance(value, dict) and key in value:
                    value = value[key]
                else:
                    errors.append(f"Missing required configuration: {section_path}")
                    break
        
        if errors:
            raise ValueError(f"Configuration validation failed: {', '.join(errors)}")
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value by key (supports dot notation)"""
        if not self._loaded:
            self.load_config()
        
        keys = key.split('.')
        value = self.config
        
        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                return default
        
        return value
    
    def set(self, key: str, value: Any):
        """Set configuration value by key (supports dot notation)"""
        keys = key.split('.')
        config = self.config
        
        for k in keys[:-1]:
            if k not in config or not isinstance(config[k], dict):
                config[k] = {}
            config = config[k]
        
        config[keys[-1]] = value
    
    def get_database_url(self) -> str:
        """Get database connection URL"""
        return self.get('database_url')
    
    def get_aws_config(self) -> Dict[str, Any]:
        """Get AWS configuration"""
        return self.get('aws', {})
    
    def get_kafka_config(self) -> Dict[str, Any]:
        """Get Kafka configuration"""
        return self.get('kafka', {})
    
    def get_processing_config(self) -> Dict[str, Any]:
        """Get processing configuration"""
        return self.get('processing', {})
    
    def get_monitoring_config(self) -> Dict[str, Any]:
        """Get monitoring configuration"""
        return self.get('monitoring', {})
    
    def get_data_sources(self) -> Dict[str, Any]:
        """Get data sources configuration"""
        return self.get('data_sources', {})
    
    def get_environment(self) -> str:
        """Get current environment"""
        return self.get('environment', 'development')
    
    def is_development(self) -> bool:
        """Check if running in development environment"""
        return self.get_environment() == 'development'
    
    def is_production(self) -> bool:
        """Check if running in production environment"""
        return self.get_environment() == 'production'


# Global configuration instance
_config_manager = None

def load_config(config_path: str = None) -> Dict[str, Any]:
    """Load configuration (singleton pattern)"""
    global _config_manager
    
    if _config_manager is None:
        _config_manager = ConfigManager(config_path)
    
    return _config_manager.load_config(config_path)

def get_config() -> ConfigManager:
    """Get configuration manager instance"""
    global _config_manager
    
    if _config_manager is None:
        raise RuntimeError("Configuration not loaded. Call load_config() first.")
    
    return _config_manager

def get_value(key: str, default: Any = None) -> Any:
    """Get configuration value by key"""
    return get_config().get(key, default)
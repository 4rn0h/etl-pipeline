import logging
import pandas as pd
import numpy as np
from typing import List, Dict, Any, Optional, Generator
from datetime import datetime, timedelta
import re
import hashlib
from connectors.kafka_connector import KafkaEventProducer
import json

logger = logging.getLogger(__name__)

class DataTransformer:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.transformation_rules = config.get('transformation_rules', {})
        self.kafka_config = config.get('kafka', {})
        self.event_producer = None
        
        # Initialize data quality rules
        self.quality_rules = {
            'required_fields': [],
            'data_types': {},
            'value_ranges': {},
            'patterns': {},
            'uniqueness': []
        }
        
    def set_event_producer(self, event_producer: KafkaEventProducer):
        """Set Kafka event producer for monitoring"""
        self.event_producer = event_producer
    
    def transform_batch(self, data: List[Dict], batch_id: str = None) -> List[Dict]:
        """Transform a batch of data records"""
        if not data:
            return []
        
        try:
            logger.info(f"Starting transformation of {len(data)} records")
            
            transformed_data = []
            errors = []
            
            for i, record in enumerate(data):
                try:
                    transformed_record = self._transform_record(record)
                    
                    # Validate transformed record
                    validation_result = self._validate_record(transformed_record)
                    if validation_result['is_valid']:
                        transformed_data.append(transformed_record)
                    else:
                        errors.append({
                            'record_index': i,
                            'record_id': record.get('id', 'unknown'),
                            'errors': validation_result['errors']
                        })
                        logger.warning(f"Record validation failed: {validation_result['errors']}")
                        
                except Exception as e:
                    errors.append({
                        'record_index': i,
                        'record_id': record.get('id', 'unknown'),
                        'errors': [str(e)]
                    })
                    logger.error(f"Transformation failed for record {i}: {e}")
            
            # Send transformation event
            if self.event_producer:
                self.event_producer.send_processing_event(
                    batch_id=batch_id or str(datetime.now().timestamp()),
                    record_count=len(transformed_data),
                    status='success' if len(errors) == 0 else 'partial',
                    errors=errors
                )
            
            logger.info(f"Transformation completed: {len(transformed_data)} successful, {len(errors)} failed")
            return transformed_data
            
        except Exception as e:
            logger.error(f"Batch transformation failed: {e}")
            if self.event_producer:
                self.event_producer.send_processing_event(
                    batch_id=batch_id or str(datetime.now().timestamp()),
                    record_count=0,
                    status='failed',
                    errors=[str(e)]
                )
            raise Exception(f"Transformation failed: {str(e)}")
    
    def _transform_record(self, record: Dict) -> Dict:
        """Apply transformation rules to a single record"""
        transformed = record.copy()
        
        # 1. Clean and standardize fields
        transformed = self._clean_fields(transformed)
        
        # 2. Apply data type conversions
        transformed = self._convert_data_types(transformed)
        
        # 3. Apply business rules
        transformed = self._apply_business_rules(transformed)
        
        # 4. Generate derived fields
        transformed = self._generate_derived_fields(transformed)
        
        # 5. Add metadata
        transformed = self._add_metadata(transformed)
        
        return transformed
    
    def _clean_fields(self, record: Dict) -> Dict:
        """Clean and standardize field values"""
        cleaned = {}
        
        for key, value in record.items():
            if isinstance(value, str):
                # Trim whitespace
                cleaned_value = value.strip()
                
                # Remove extra spaces
                cleaned_value = re.sub(r'\s+', ' ', cleaned_value)
                
                # Handle empty strings
                if cleaned_value == '':
                    cleaned_value = None
                
                cleaned[key] = cleaned_value
            else:
                cleaned[key] = value
        
        return cleaned
    
    def _convert_data_types(self, record: Dict) -> Dict:
        """Convert fields to appropriate data types"""
        converted = record.copy()
        type_conversions = self.transformation_rules.get('type_conversions', {})
        
        for field, target_type in type_conversions.items():
            if field in converted and converted[field] is not None:
                try:
                    if target_type == 'integer':
                        converted[field] = int(float(converted[field]))
                    elif target_type == 'float':
                        converted[field] = float(converted[field])
                    elif target_type == 'datetime':
                        converted[field] = self._parse_datetime(converted[field])
                    elif target_type == 'boolean':
                        converted[field] = self._parse_boolean(converted[field])
                    elif target_type == 'string':
                        converted[field] = str(converted[field])
                except (ValueError, TypeError) as e:
                    logger.warning(f"Failed to convert {field} to {target_type}: {e}")
                    converted[field] = None
        
        return converted
    
    def _parse_datetime(self, value: Any) -> Optional[str]:
        """Parse datetime from various formats"""
        if not value:
            return None
        
        try:
            # Handle string timestamps
            if isinstance(value, str):
                # Try common datetime formats
                formats = [
                    '%Y-%m-%d %H:%M:%S',
                    '%Y-%m-%dT%H:%M:%S',
                    '%Y-%m-%d',
                    '%m/%d/%Y %H:%M:%S',
                    '%m/%d/%Y',
                    '%Y%m%d%H%M%S'
                ]
                
                for fmt in formats:
                    try:
                        dt = datetime.strptime(value, fmt)
                        return dt.isoformat()
                    except ValueError:
                        continue
                
                # Try parsing as timestamp
                try:
                    timestamp = float(value)
                    if timestamp > 0:
                        dt = datetime.fromtimestamp(timestamp)
                        return dt.isoformat()
                except (ValueError, TypeError):
                    pass
            
            # Handle datetime objects
            elif isinstance(value, datetime):
                return value.isoformat()
            
            return None
            
        except Exception as e:
            logger.warning(f"Failed to parse datetime: {value} - {e}")
            return None
    
    def _parse_boolean(self, value: Any) -> bool:
        """Parse boolean from various representations"""
        if isinstance(value, bool):
            return value
        elif isinstance(value, (int, float)):
            return bool(value)
        elif isinstance(value, str):
            true_values = ['true', 'yes', '1', 'y', 't']
            false_values = ['false', 'no', '0', 'n', 'f']
            lower_val = value.lower().strip()
            if lower_val in true_values:
                return True
            elif lower_val in false_values:
                return False
        
        return False
    
    def _apply_business_rules(self, record: Dict) -> Dict:
        """Apply business-specific transformation rules"""
        transformed = record.copy()
        business_rules = self.transformation_rules.get('business_rules', {})
        
        # Example: Categorize amounts
        if 'amount' in transformed and transformed['amount'] is not None:
            amount = transformed['amount']
            if amount < 10:
                transformed['amount_category'] = 'small'
            elif amount < 100:
                transformed['amount_category'] = 'medium'
            else:
                transformed['amount_category'] = 'large'
        
        # Example: Age group categorization
        if 'age' in transformed and transformed['age'] is not None:
            age = transformed['age']
            if age < 18:
                transformed['age_group'] = 'minor'
            elif age < 65:
                transformed['age_group'] = 'adult'
            else:
                transformed['age_group'] = 'senior'
        
        # Apply custom rules from config
        for rule_name, rule_config in business_rules.items():
            try:
                if rule_config.get('type') == 'mapping':
                    field = rule_config['field']
                    mapping = rule_config['mapping']
                    if field in transformed:
                        transformed[field] = mapping.get(transformed[field], transformed[field])
            except Exception as e:
                logger.warning(f"Failed to apply business rule {rule_name}: {e}")
        
        return transformed
    
    def _generate_derived_fields(self, record: Dict) -> Dict:
        """Generate additional derived fields"""
        derived = record.copy()
        
        # Generate record hash for deduplication
        record_str = json.dumps(record, sort_keys=True, default=str)
        derived['record_hash'] = hashlib.md5(record_str.encode()).hexdigest()
        
        # Generate full name if first and last names exist
        if all(field in derived for field in ['first_name', 'last_name']):
            if derived['first_name'] and derived['last_name']:
                derived['full_name'] = f"{derived['first_name']} {derived['last_name']}"
        
        # Calculate age from birth date
        if 'birth_date' in derived and derived['birth_date']:
            try:
                birth_date = datetime.fromisoformat(derived['birth_date'].replace('Z', '+00:00'))
                today = datetime.now()
                age = today.year - birth_date.year - ((today.month, today.day) < (birth_date.month, birth_date.day))
                derived['age'] = max(0, age)
            except Exception as e:
                logger.warning(f"Failed to calculate age from birth_date: {e}")
        
        return derived
    
    def _add_metadata(self, record: Dict) -> Dict:
        """Add transformation metadata"""
        metadata = record.copy()
        
        # Add transformation timestamp
        metadata['_transformed_at'] = datetime.now().isoformat()
        
        # Add transformation version
        metadata['_transformation_version'] = '1.0'
        
        return metadata
    
    def _validate_record(self, record: Dict) -> Dict[str, Any]:
        """Validate transformed record against quality rules"""
        errors = []
        
        # Check required fields
        for field in self.quality_rules['required_fields']:
            if field not in record or record[field] is None:
                errors.append(f"Required field missing: {field}")
        
        # Check data types
        for field, expected_type in self.quality_rules['data_types'].items():
            if field in record and record[field] is not None:
                if expected_type == 'numeric' and not isinstance(record[field], (int, float)):
                    errors.append(f"Field {field} should be numeric")
                elif expected_type == 'string' and not isinstance(record[field], str):
                    errors.append(f"Field {field} should be string")
        
        # Check value ranges
        for field, range_config in self.quality_rules['value_ranges'].items():
            if field in record and record[field] is not None:
                min_val = range_config.get('min')
                max_val = range_config.get('max')
                value = record[field]
                
                if min_val is not None and value < min_val:
                    errors.append(f"Field {field} below minimum value: {value} < {min_val}")
                if max_val is not None and value > max_val:
                    errors.append(f"Field {field} above maximum value: {value} > {max_val}")
        
        return {
            'is_valid': len(errors) == 0,
            'errors': errors
        }
    
    def set_quality_rules(self, rules: Dict[str, Any]):
        """Set data quality validation rules"""
        self.quality_rules.update(rules)
    
    def transform_stream(self, data_stream: Generator[List[Dict], None, None]) -> Generator[List[Dict], None, None]:
        """Transform data from a stream/generator"""
        for batch in data_stream:
            try:
                transformed_batch = self.transform_batch(batch)
                yield transformed_batch
            except Exception as e:
                logger.error(f"Stream transformation failed: {e}")
                yield []
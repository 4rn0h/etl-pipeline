import boto3
import logging
from typing import List, Dict, Any, Optional, Generator, IO
from botocore.exceptions import ClientError, NoCredentialsError
import pandas as pd
import io
import json
import gzip
from datetime import datetime, timedelta
import os
from threading import Lock
import tempfile

logger = logging.getLogger(__name__)

class S3Connector:
    """S3 connector for reading and writing data in the ETL pipeline"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.aws_config = config.get('aws', {})
        self.s3_client = None
        self.s3_resource = None
        self._lock = Lock()
        
    def get_client(self):
        """Get or create S3 client with thread safety"""
        with self._lock:
            if not self.s3_client:
                try:
                    self.s3_client = boto3.client(
                        's3',
                        aws_access_key_id=self.aws_config.get('access_key_id'),
                        aws_secret_access_key=self.aws_config.get('secret_access_key'),
                        region_name=self.aws_config.get('region', 'us-east-1'),
                        endpoint_url=self.aws_config.get('endpoint_url')  # For local testing with MinIO
                    )
                    logger.info("S3 client created successfully")
                except NoCredentialsError:
                    logger.error("AWS credentials not found")
                    raise
                except Exception as e:
                    logger.error(f"Failed to create S3 client: {e}")
                    raise
            return self.s3_client
    
    def get_resource(self):
        """Get or create S3 resource"""
        with self._lock:
            if not self.s3_resource:
                try:
                    self.s3_resource = boto3.resource(
                        's3',
                        aws_access_key_id=self.aws_config.get('access_key_id'),
                        aws_secret_access_key=self.aws_config.get('secret_access_key'),
                        region_name=self.aws_config.get('region', 'us-east-1'),
                        endpoint_url=self.aws_config.get('endpoint_url')
                    )
                except Exception as e:
                    logger.error(f"Failed to create S3 resource: {e}")
                    raise
            return self.s3_resource
    
    def list_buckets(self) -> List[str]:
        """List all S3 buckets"""
        try:
            client = self.get_client()
            response = client.list_buckets()
            return [bucket['Name'] for bucket in response['Buckets']]
        except ClientError as e:
            logger.error(f"Failed to list buckets: {e}")
            raise
    
    def create_bucket(self, bucket_name: str) -> bool:
        """Create an S3 bucket if it doesn't exist"""
        try:
            client = self.get_client()
            
            # Check if bucket exists
            try:
                client.head_bucket(Bucket=bucket_name)
                logger.info(f"Bucket {bucket_name} already exists")
                return True
            except ClientError:
                # Bucket doesn't exist, create it
                pass
            
            # Create bucket
            client.create_bucket(Bucket=bucket_name)
            logger.info(f"Bucket {bucket_name} created successfully")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to create bucket {bucket_name}: {e}")
            return False
    
    def list_objects(self, bucket_name: str, prefix: str = '') -> List[Dict]:
        """List objects in a bucket with optional prefix"""
        try:
            client = self.get_client()
            objects = []
            
            paginator = client.get_paginator('list_objects_v2')
            page_iterator = paginator.paginate(Bucket=bucket_name, Prefix=prefix)
            
            for page in page_iterator:
                if 'Contents' in page:
                    for obj in page['Contents']:
                        objects.append({
                            'key': obj['Key'],
                            'size': obj['Size'],
                            'last_modified': obj['LastModified'],
                            'etag': obj['ETag']
                        })
            
            return objects
            
        except ClientError as e:
            logger.error(f"Failed to list objects in {bucket_name}: {e}")
            return []
    
    def read_json_file(self, bucket_name: str, key: str) -> List[Dict]:
        """Read and parse JSON file from S3"""
        try:
            client = self.get_client()
            response = client.get_object(Bucket=bucket_name, Key=key)
            
            # Handle gzipped files
            if key.endswith('.gz'):
                content = gzip.decompress(response['Body'].read()).decode('utf-8')
            else:
                content = response['Body'].read().decode('utf-8')
            
            data = json.loads(content)
            logger.debug(f"Read {len(data) if isinstance(data, list) else 1} records from s3://{bucket_name}/{key}")
            return data if isinstance(data, list) else [data]
            
        except ClientError as e:
            logger.error(f"Failed to read JSON file s3://{bucket_name}/{key}: {e}")
            raise
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse JSON from s3://{bucket_name}/{key}: {e}")
            raise
    
    def read_csv_file(self, bucket_name: str, key: str, **kwargs) -> pd.DataFrame:
        """Read CSV file from S3 into pandas DataFrame"""
        try:
            client = self.get_client()
            response = client.get_object(Bucket=bucket_name, Key=key)
            
            # Read into pandas
            df = pd.read_csv(response['Body'], **kwargs)
            logger.debug(f"Read CSV with {len(df)} rows from s3://{bucket_name}/{key}")
            return df
            
        except ClientError as e:
            logger.error(f"Failed to read CSV file s3://{bucket_name}/{key}: {e}")
            raise
        except Exception as e:
            logger.error(f"Failed to parse CSV from s3://{bucket_name}/{key}: {e}")
            raise
    
    def read_file_stream(self, bucket_name: str, key: str, chunk_size: int = 8192) -> Generator[bytes, None, None]:
        """Read file from S3 as a stream for large files"""
        try:
            client = self.get_client()
            response = client.get_object(Bucket=bucket_name, Key=key)
            
            stream = response['Body']
            while True:
                chunk = stream.read(chunk_size)
                if not chunk:
                    break
                yield chunk
                
        except ClientError as e:
            logger.error(f"Failed to stream file s3://{bucket_name}/{key}: {e}")
            raise
    
    def write_json_file(self, bucket_name: str, key: str, data: List[Dict], compress: bool = True) -> bool:
        """Write data as JSON file to S3"""
        try:
            client = self.get_client()
            
            # Convert to JSON
            json_data = json.dumps(data, indent=2)
            bytes_data = json_data.encode('utf-8')
            
            # Compress if requested
            if compress:
                bytes_data = gzip.compress(bytes_data)
                key = f"{key}.gz"
            
            # Upload to S3
            client.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=bytes_data,
                ContentType='application/json'
            )
            
            logger.info(f"Written {len(data)} records to s3://{bucket_name}/{key}")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to write JSON file to s3://{bucket_name}/{key}: {e}")
            return False
    
    def write_csv_file(self, bucket_name: str, key: str, df: pd.DataFrame, **kwargs) -> bool:
        """Write DataFrame as CSV file to S3"""
        try:
            client = self.get_client()
            
            # Convert DataFrame to CSV in memory
            csv_buffer = io.StringIO()
            df.to_csv(csv_buffer, index=False, **kwargs)
            
            # Upload to S3
            client.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=csv_buffer.getvalue(),
                ContentType='text/csv'
            )
            
            logger.info(f"Written DataFrame with {len(df)} rows to s3://{bucket_name}/{key}")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to write CSV file to s3://{bucket_name}/{key}: {e}")
            return False
    
    def write_file(self, bucket_name: str, key: str, file_path: str) -> bool:
        """Upload a local file to S3"""
        try:
            client = self.get_client()
            
            client.upload_file(
                Filename=file_path,
                Bucket=bucket_name,
                Key=key
            )
            
            logger.info(f"Uploaded {file_path} to s3://{bucket_name}/{key}")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to upload file to s3://{bucket_name}/{key}: {e}")
            return False
        except FileNotFoundError:
            logger.error(f"Local file not found: {file_path}")
            return False
    
    def delete_file(self, bucket_name: str, key: str) -> bool:
        """Delete a file from S3"""
        try:
            client = self.get_client()
            client.delete_object(Bucket=bucket_name, Key=key)
            logger.info(f"Deleted s3://{bucket_name}/{key}")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to delete s3://{bucket_name}/{key}: {e}")
            return False
    
    def copy_file(self, source_bucket: str, source_key: str, 
                 dest_bucket: str, dest_key: str) -> bool:
        """Copy file between S3 locations"""
        try:
            client = self.get_client()
            
            copy_source = {
                'Bucket': source_bucket,
                'Key': source_key
            }
            
            client.copy_object(
                CopySource=copy_source,
                Bucket=dest_bucket,
                Key=dest_key
            )
            
            logger.info(f"Copied s3://{source_bucket}/{source_key} to s3://{dest_bucket}/{dest_key}")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to copy file: {e}")
            return False
    
    def get_file_size(self, bucket_name: str, key: str) -> Optional[int]:
        """Get file size in bytes"""
        try:
            client = self.get_client()
            response = client.head_object(Bucket=bucket_name, Key=key)
            return response['ContentLength']
        except ClientError as e:
            logger.error(f"Failed to get file size for s3://{bucket_name}/{key}: {e}")
            return None
    
    def download_file(self, bucket_name: str, key: str, local_path: str) -> bool:
        """Download file from S3 to local path"""
        try:
            client = self.get_client()
            
            # Create directory if it doesn't exist
            os.makedirs(os.path.dirname(local_path), exist_ok=True)
            
            client.download_file(
                Bucket=bucket_name,
                Key=key,
                Filename=local_path
            )
            
            logger.info(f"Downloaded s3://{bucket_name}/{key} to {local_path}")
            return True
            
        except ClientError as e:
            logger.error(f"Failed to download s3://{bucket_name}/{key}: {e}")
            return False
    
    def generate_presigned_url(self, bucket_name: str, key: str, 
                             expiration: int = 3600) -> Optional[str]:
        """Generate presigned URL for temporary access"""
        try:
            client = self.get_client()
            url = client.generate_presigned_url(
                'get_object',
                Params={'Bucket': bucket_name, 'Key': key},
                ExpiresIn=expiration
            )
            return url
        except ClientError as e:
            logger.error(f"Failed to generate presigned URL for s3://{bucket_name}/{key}: {e}")
            return None


class S3DataManager:
    """High-level S3 data management for ETL pipeline"""
    
    def __init__(self, s3_connector: S3Connector, config: Dict[str, Any]):
        self.connector = s3_connector
        self.config = config
        self.raw_bucket = config.get('raw_bucket', 'etl-raw-data')
        self.processed_bucket = config.get('processed_bucket', 'etl-processed-data')
        self.archive_bucket = config.get('archive_bucket', 'etl-archive')
        
        # Initialize buckets
        self._initialize_buckets()
    
    def _initialize_buckets(self):
        """Create necessary buckets if they don't exist"""
        buckets = [self.raw_bucket, self.processed_bucket, self.archive_bucket]
        for bucket in buckets:
            self.connector.create_bucket(bucket)
    
    def store_raw_data(self, data: List[Dict], source: str, date: datetime, 
                      file_format: str = 'json') -> str:
        """Store raw data in S3 with organized structure"""
        date_str = date.strftime('%Y/%m/%d')
        timestamp = date.strftime('%Y%m%d_%H%M%S')
        
        key = f"raw/{source}/{date_str}/{source}_{timestamp}.{file_format}"
        
        if file_format == 'json':
            success = self.connector.write_json_file(self.raw_bucket, key, data)
        else:
            # Convert to DataFrame for CSV
            df = pd.DataFrame(data)
            success = self.connector.write_csv_file(self.raw_bucket, key, df)
        
        if success:
            logger.info(f"Stored raw data for {source} at s3://{self.raw_bucket}/{key}")
            return key
        else:
            raise Exception(f"Failed to store raw data for {source}")
    
    def store_processed_data(self, data: List[Dict], process_name: str, 
                           date: datetime, file_format: str = 'json') -> str:
        """Store processed data in S3"""
        date_str = date.strftime('%Y/%m/%d')
        timestamp = date.strftime('%Y%m%d_%H%M%S')
        
        key = f"processed/{process_name}/{date_str}/{process_name}_{timestamp}.{file_format}"
        
        if file_format == 'json':
            success = self.connector.write_json_file(self.processed_bucket, key, data)
        else:
            df = pd.DataFrame(data)
            success = self.connector.write_csv_file(self.processed_bucket, key, df)
        
        if success:
            logger.info(f"Stored processed data for {process_name} at s3://{self.processed_bucket}/{key}")
            return key
        else:
            raise Exception(f"Failed to store processed data for {process_name}")
    
    def archive_file(self, source_bucket: str, source_key: str, 
                    archive_reason: str = 'processed') -> bool:
        """Archive a file to the archive bucket"""
        date_str = datetime.now().strftime('%Y/%m/%d')
        archive_key = f"archive/{date_str}/{archive_reason}/{os.path.basename(source_key)}"
        
        return self.connector.copy_file(
            source_bucket, source_key,
            self.archive_bucket, archive_key
        )
    
    def list_raw_files(self, source: str, date: datetime = None) -> List[Dict]:
        """List raw files for a source and optional date"""
        prefix = f"raw/{source}/"
        if date:
            date_str = date.strftime('%Y/%m/%d')
            prefix += f"{date_str}/"
        
        return self.connector.list_objects(self.raw_bucket, prefix)
    
    def read_latest_raw_data(self, source: str, date: datetime = None) -> List[Dict]:
        """Read the latest raw data for a source"""
        files = self.list_raw_files(source, date)
        if not files:
            return []
        
        # Sort by last modified (newest first)
        files.sort(key=lambda x: x['last_modified'], reverse=True)
        latest_file = files[0]
        
        return self.connector.read_json_file(self.raw_bucket, latest_file['key'])
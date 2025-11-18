import psycopg2
from psycopg2.extras import RealDictCursor
import logging
from typing import List, Dict, Any

logger = logging.getLogger(__name__)

class DatabaseConnector:
    def __init__(self, connection_string: str):
        self.connection_string = connection_string
        self.conn = None
    
    def connect(self):
        """Establish database connection"""
        try:
            self.conn = psycopg2.connect(self.connection_string)
            logger.info("Database connection established")
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise
    
    def execute_query(self, query: str, params: tuple = None) -> List[Dict]:
        """Execute a query and return results"""
        try:
            with self.conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(query, params)
                if query.strip().upper().startswith('SELECT'):
                    return cursor.fetchall()
                self.conn.commit()
                return []
        except Exception as e:
            self.conn.rollback()
            logger.error(f"Query execution failed: {e}")
            raise
    
    def batch_insert(self, table: str, data: List[Dict]):
        """Insert data in batches for better performance"""
        if not data:
            return
        
        columns = data[0].keys()
        query = f"""
            INSERT INTO {table} ({', '.join(columns)})
            VALUES ({', '.join(['%s'] * len(columns))})
        """
        
        try:
            with self.conn.cursor() as cursor:
                # Convert dict values to tuples in correct order
                values = [tuple(item[col] for col in columns) for item in data]
                cursor.executemany(query, values)
                self.conn.commit()
                logger.info(f"Inserted {len(data)} records into {table}")
        except Exception as e:
            self.conn.rollback()
            logger.error(f"Batch insert failed: {e}")
            raise
    
    def close(self):
        """Close database connection"""
        if self.conn:
            self.conn.close()
            logger.info("Database connection closed")
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
import logging

logger = logging.getLogger(__name__)

def create_database():
    """Create database and tables"""
    
    # First connect to default postgres database to create our database
    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        user="postgres",
        password="password"
    )
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    cursor = conn.cursor()
    
    try:
        # Create database
        cursor.execute("CREATE DATABASE etl_pipeline;")
        logger.info("Database 'etl_pipeline' created successfully")
    except psycopg2.Error as e:
        logger.warning(f"Database might already exist: {e}")
    finally:
        cursor.close()
        conn.close()

def create_tables():
    """Create necessary tables for the ETL pipeline"""
    
    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        database="etl_pipeline",
        user="postgres",
        password="password"
    )
    cursor = conn.cursor()
    
    # Table for processed data
    cursor.execute("""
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
        batch_id VARCHAR(100)
    );
    """)
    
    # Table for pipeline monitoring
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS pipeline_metrics (
        id SERIAL PRIMARY KEY,
        run_date DATE NOT NULL,
        records_processed INTEGER NOT NULL,
        processing_time_seconds DECIMAL(10,2),
        status VARCHAR(20) NOT NULL,
        error_message TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)
    
    # Table for data quality checks
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS data_quality_checks (
        id SERIAL PRIMARY KEY,
        check_name VARCHAR(100) NOT NULL,
        check_date DATE NOT NULL,
        records_checked INTEGER NOT NULL,
        records_failed INTEGER NOT NULL,
        check_status VARCHAR(20) NOT NULL,
        details TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)
    
    conn.commit()
    cursor.close()
    conn.close()
    logger.info("Tables created successfully")

if __name__ == "__main__":
    create_database()
    create_tables()
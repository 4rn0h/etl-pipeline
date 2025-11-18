#!/bin/bash

# ETL Pipeline Setup Script
# Usage: ./scripts/setup.sh [environment]
# Example: ./scripts/setup.sh development

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Default environment
ENVIRONMENT=${1:-development}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

log() {
    echo -e "${GREEN}[$(date +'%Y-%m-%d %H:%M:%S')] $1${NC}"
}

warn() {
    echo -e "${YELLOW}[$(date +'%Y-%m-%d %H:%M:%S')] WARNING: $1${NC}"
}

error() {
    echo -e "${RED}[$(date +'%Y-%m-%d %H:%M:%S')] ERROR: $1${NC}"
    exit 1
}

check_dependencies() {
    log "Checking system dependencies..."
    
    # Check Docker
    if ! command -v docker &> /dev/null; then
        error "Docker is not installed. Please install Docker first."
    fi
    
    # Check Docker Compose
    if ! command -v docker-compose &> /dev/null; then
        error "Docker Compose is not installed. Please install Docker Compose first."
    fi
    
    # Check Python
    if ! command -v python3 &> /dev/null; then
        error "Python 3 is not installed. Please install Python 3.8 or higher."
    fi
    
    log "All dependencies are satisfied"
}

create_directories() {
    log "Creating necessary directories..."
    
    directories=(
        "$PROJECT_ROOT/storage/checkpoints"
        "$PROJECT_ROOT/storage/recovery"
        "$PROJECT_ROOT/logs"
        "$PROJECT_ROOT/data"
        "$PROJECT_ROOT/temp"
        "$PROJECT_ROOT/backups"
    )
    
    for dir in "${directories[@]}"; do
        mkdir -p "$dir"
        log "Created: $dir"
    done
    
    # Set proper permissions
    chmod -R 755 "$PROJECT_ROOT/storage"
    chmod -R 755 "$PROJECT_ROOT/logs"
}

setup_virtualenv() {
    log "Setting up Python virtual environment..."
    
    if [ ! -d "$PROJECT_ROOT/venv" ]; then
        python3 -m venv "$PROJECT_ROOT/venv"
        log "Virtual environment created"
    else
        log "Virtual environment already exists"
    fi
    
    # Activate virtual environment
    source "$PROJECT_ROOT/venv/bin/activate"
    
    # Upgrade pip
    pip install --upgrade pip
    
    # Install dependencies
    log "Installing Python dependencies..."
    pip install -r "$PROJECT_ROOT/requirements.txt"
    
    # Install development dependencies if in development mode
    if [ "$ENVIRONMENT" = "development" ]; then
        pip install -r "$PROJECT_ROOT/requirements-dev.txt" 2>/dev/null || warn "No development requirements file found"
    fi
}

setup_environment_variables() {
    log "Setting up environment variables..."
    
    # Create .env file if it doesn't exist
    if [ ! -f "$PROJECT_ROOT/.env" ]; then
        cat > "$PROJECT_ROOT/.env" << EOF
# ETL Pipeline Environment Configuration
ENVIRONMENT=$ENVIRONMENT
LOG_LEVEL=INFO

# Database Configuration
DATABASE_URL=postgresql://etl_user:etl_password@localhost:5432/etl_pipeline
REDIS_URL=redis://localhost:6379/0

# AWS Configuration (for S3, etc.)
AWS_ACCESS_KEY_ID=your_access_key_here
AWS_SECRET_ACCESS_KEY=your_secret_key_here
AWS_DEFAULT_REGION=us-east-1
S3_BUCKET=your-bucket-name

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=etl-events

# Monitoring
PROMETHEUS_PORT=9090
GRAFANA_PORT=3000

# Application Settings
BATCH_SIZE=10000
MAX_WORKERS=4
CHUNK_SIZE=100MB
EOF
        log "Created .env file. Please update with your actual credentials."
    else
        log ".env file already exists"
    fi
}

generate_sample_data() {
    log "Generating sample data for testing..."
    
    # Activate virtual environment
    source "$PROJECT_ROOT/venv/bin/activate"
    
    if [ -f "$PROJECT_ROOT/scripts/generate_sample_data.py" ]; then
        python "$PROJECT_ROOT/scripts/generate_sample_data.py"
        log "Sample data generated successfully"
    else
        warn "Sample data generator not found at scripts/generate_sample_data.py"
    fi
}

start_services() {
    log "Starting Docker services..."
    
    cd "$PROJECT_ROOT"
    
    # Start base services (PostgreSQL, Redis)
    docker-compose up -d postgres redis
    
    # Wait for PostgreSQL to be ready
    log "Waiting for PostgreSQL to be ready..."
    until docker-compose exec postgres pg_isready -U etl_user -d etl_pipeline; do
        sleep 5
    done
    
    log "Base services started successfully"
}

run_migrations() {
    log "Running database migrations..."
    
    source "$PROJECT_ROOT/venv/bin/activate"
    
    if [ -f "$PROJECT_ROOT/scripts/setup_database.py" ]; then
        python "$PROJECT_ROOT/scripts/setup_database.py"
        log "Database migrations completed"
    else
        warn "Database setup script not found"
    fi
}

run_health_checks() {
    log "Running health checks..."
    
    source "$PROJECT_ROOT/venv/bin/activate"
    
    # Test database connection
    if python -c "
import psycopg2
try:
    conn = psycopg2.connect('postgresql://etl_user:etl_password@localhost:5432/etl_pipeline')
    print('Database connection: OK')
    conn.close()
except Exception as e:
    print(f'Database connection: FAILED - {e}')
    exit(1)
"; then
        log "Database health check: PASSED"
    else
        error "Database health check: FAILED"
    fi
    
    # Test Redis connection
    if python -c "
import redis
try:
    r = redis.Redis(host='localhost', port=6379, db=0)
    r.ping()
    print('Redis connection: OK')
except Exception as e:
    print(f'Redis connection: FAILED - {e}')
    exit(1)
"; then
        log "Redis health check: PASSED"
    else
        warn "Redis health check: FAILED - Redis might still be starting up"
    fi
}

display_next_steps() {
    log "Setup completed successfully!"
    echo
    echo -e "${BLUE}Next steps:${NC}"
    echo "1. Update your credentials in .env file"
    echo "2. Run tests: ./scripts/monitoring.sh test"
    echo "3. Start the pipeline: ./scripts/deploy.sh $ENVIRONMENT"
    echo "4. Monitor the system: ./scripts/monitoring.sh status"
    echo
    echo -e "${YELLOW}Important URLs:${NC}"
    echo "PostgreSQL: localhost:5432"
    echo "Redis: localhost:6379"
    echo "Prometheus: localhost:9090 (when started)"
    echo "Grafana: localhost:3000 (when started)"
    echo
}

main() {
    log "Starting ETL Pipeline setup for environment: $ENVIRONMENT"
    
    check_dependencies
    create_directories
    setup_virtualenv
    setup_environment_variables
    start_services
    sleep 10  # Wait for services to initialize
    run_migrations
    generate_sample_data
    run_health_checks
    display_next_steps
    
    log "Setup completed successfully!"
}

main "$@"
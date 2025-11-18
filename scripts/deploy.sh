#!/bin/bash

# ETL Pipeline Deployment Script
# Usage: ./scripts/deploy.sh [environment] [action]
# Example: ./scripts/deploy.sh production start

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
ENVIRONMENT=${1:-development}
ACTION=${2:-start}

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

check_environment() {
    if [[ ! "$ENVIRONMENT" =~ ^(development|staging|production)$ ]]; then
        error "Invalid environment: $ENVIRONMENT. Must be one of: development, staging, production"
    fi
    
    if [ ! -f "$PROJECT_ROOT/config/$ENVIRONMENT.yaml" ]; then
        warn "Configuration file for $ENVIRONMENT not found: config/$ENVIRONMENT.yaml"
    fi
}

build_images() {
    log "Building Docker images for $ENVIRONMENT environment..."
    
    cd "$PROJECT_ROOT"
    
    # Build with environment-specific tags
    docker-compose build \
        --build-arg ENVIRONMENT="$ENVIRONMENT" \
        --build-arg BUILD_DATE="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
    
    log "Docker images built successfully"
}

run_tests() {
    if [ "$ENVIRONMENT" != "production" ]; then
        log "Running tests before deployment..."
        
        source "$PROJECT_ROOT/venv/bin/activate"
        
        # Run unit tests
        python -m pytest tests/ -v --cov=src --cov-report=html
        
        # Run integration tests if in staging or production
        if [ "$ENVIRONMENT" != "development" ]; then
            python -m pytest tests/integration/ -v
        fi
        
        log "Tests completed successfully"
    else
        warn "Skipping tests in production mode. Run tests manually before deployment."
    fi
}

migrate_database() {
    log "Running database migrations..."
    
    source "$PROJECT_ROOT/venv/bin/activate"
    
    # Check if there are pending migrations
    if [ -f "$PROJECT_ROOT/alembic/versions" ]; then
        python -m alembic upgrade head
        log "Database migrations applied"
    else
        log "No database migrations to apply"
    fi
}

deploy_services() {
    log "Deploying services to $ENVIRONMENT environment..."
    
    cd "$PROJECT_ROOT"
    
    case "$ACTION" in
        "start")
            docker-compose up -d
            ;;
        "stop")
            docker-compose down
            ;;
        "restart")
            docker-compose restart
            ;;
        "scale")
            SCALE_WORKERS=${3:-2}
            docker-compose up -d --scale etl-worker=$SCALE_WORKERS
            ;;
        "update")
            docker-compose pull
            docker-compose up -d
            ;;
        *)
            error "Invalid action: $ACTION. Must be one of: start, stop, restart, scale, update"
            ;;
    esac
    
    log "Services deployment completed: $ACTION"
}

wait_for_services() {
    log "Waiting for services to be healthy..."
    
    # Wait for PostgreSQL
    until docker-compose exec postgres pg_isready -U etl_user -d etl_pipeline > /dev/null 2>&1; do
        sleep 5
    done
    
    # Wait for Redis
    until docker-compose exec redis redis-cli ping > /dev/null 2>&1; do
        sleep 5
    done
    
    # Wait for main application
    until curl -s http://localhost:8080/health > /dev/null 2>&1; do
        sleep 5
    done
    
    log "All services are healthy and ready"
}

run_smoke_tests() {
    log "Running smoke tests..."
    
    source "$PROJECT_ROOT/venv/bin/activate"
    
    # Test basic functionality
    if python -c "
import requests
import sys

# Test health endpoint
try:
    response = requests.get('http://localhost:8080/health', timeout=10)
    if response.status_code == 200:
        print('Health endpoint: OK')
    else:
        print(f'Health endpoint: FAILED - Status {response.status_code}')
        sys.exit(1)
except Exception as e:
    print(f'Health endpoint: FAILED - {e}')
    sys.exit(1)

# Test metrics endpoint
try:
    response = requests.get('http://localhost:9090/metrics', timeout=10)
    if response.status_code == 200:
        print('Metrics endpoint: OK')
    else:
        print(f'Metrics endpoint: FAILED - Status {response.status_code}')
        sys.exit(1)
except Exception as e:
    print(f'Metrics endpoint: FAILED - {e}')
    sys.exit(1)
"; then
        log "Smoke tests: PASSED"
    else
        error "Smoke tests: FAILED"
    fi
}

create_backup() {
    if [ "$ENVIRONMENT" = "production" ]; then
        log "Creating database backup before deployment..."
        
        BACKUP_DIR="$PROJECT_ROOT/backups/$(date +'%Y%m%d_%H%M%S')"
        mkdir -p "$BACKUP_DIR"
        
        # Backup PostgreSQL
        docker-compose exec postgres pg_dump -U etl_user etl_pipeline > "$BACKUP_DIR/etl_pipeline_backup.sql"
        
        # Backup Redis (if data persistence is enabled)
        docker-compose exec redis redis-cli SAVE
        docker cp "$(docker-compose ps -q redis)":/data/dump.rdb "$BACKUP_DIR/redis_dump.rdb"
        
        log "Backup created in: $BACKUP_DIR"
    fi
}

deploy_monitoring() {
    log "Deploying monitoring stack..."
    
    cd "$PROJECT_ROOT"
    
    # Start monitoring services
    docker-compose up -d prometheus grafana
    
    # Wait for monitoring services
    until curl -s http://localhost:9090/-/ready > /dev/null 2>&1; do
        sleep 5
    done
    
    until curl -s http://localhost:3000/api/health > /dev/null 2>&1; do
        sleep 5
    done
    
    # Import Grafana dashboards if available
    if [ -f "$PROJECT_ROOT/monitoring/grafana/dashboards" ]; then
        log "Importing Grafana dashboards..."
        # Add dashboard import logic here
    fi
    
    log "Monitoring stack deployed"
}

display_deployment_info() {
    log "Deployment to $ENVIRONMENT completed successfully!"
    echo
    echo -e "${BLUE}Deployment Summary:${NC}"
    echo "Environment: $ENVIRONMENT"
    echo "Action: $ACTION"
    echo "Timestamp: $(date)"
    echo
    echo -e "${YELLOW}Service Status:${NC}"
    docker-compose ps
    echo
    echo -e "${YELLOW}Important URLs:${NC}"
    echo "Application: http://localhost:8080"
    echo "Prometheus: http://localhost:9090"
    echo "Grafana: http://localhost:3000"
    echo "Database: localhost:5432"
    echo
    echo -e "${GREEN}To view logs: docker-compose logs -f${NC}"
    echo -e "${GREEN}To scale workers: ./scripts/deploy.sh $ENVIRONMENT scale <num_workers>${NC}"
}

main() {
    log "Starting deployment to $ENVIRONMENT environment..."
    
    check_environment
    
    case "$ACTION" in
        "start"|"restart"|"update")
            create_backup
            build_images
            run_tests
            migrate_database
            deploy_services
            wait_for_services
            deploy_monitoring
            run_smoke_tests
            ;;
        "stop")
            deploy_services
            ;;
        "scale")
            deploy_services
            wait_for_services
            ;;
        *)
            error "Invalid action: $ACTION"
            ;;
    esac
    
    display_deployment_info
}

main "$@"
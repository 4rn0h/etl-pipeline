#!/bin/bash

# ETL Pipeline Monitoring Script
# Usage: ./scripts/monitoring.sh [command] [options]
# Example: ./scripts/monitoring.sh status

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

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
}

check_services() {
    log "Checking service status..."
    
    cd "$PROJECT_ROOT"
    
    echo -e "\n${BLUE}Docker Services:${NC}"
    docker-compose ps
    
    echo -e "\n${BLUE}Service Health:${NC}"
    
    # Check PostgreSQL
    if docker-compose exec postgres pg_isready -U etl_user -d etl_pipeline > /dev/null 2>&1; then
        echo -e "PostgreSQL: ${GREEN}HEALTHY${NC}"
    else
        echo -e "PostgreSQL: ${RED}UNHEALTHY${NC}"
    fi
    
    # Check Redis
    if docker-compose exec redis redis-cli ping > /dev/null 2>&1; then
        echo -e "Redis: ${GREEN}HEALTHY${NC}"
    else
        echo -e "Redis: ${RED}UNHEALTHY${NC}"
    fi
    
    # Check Application
    if curl -s http://localhost:8080/health > /dev/null 2>&1; then
        echo -e "ETL Application: ${GREEN}HEALTHY${NC}"
    else
        echo -e "ETL Application: ${RED}UNHEALTHY${NC}"
    fi
    
    # Check Prometheus
    if curl -s http://localhost:9090/-/ready > /dev/null 2>&1; then
        echo -e "Prometheus: ${GREEN}HEALTHY${NC}"
    else
        echo -e "Prometheus: ${RED}UNHEALTHY${NC}"
    fi
    
    # Check Grafana
    if curl -s http://localhost:3000/api/health > /dev/null 2>&1; then
        echo -e "Grafana: ${GREEN}HEALTHY${NC}"
    else
        echo -e "Grafana: ${RED}UNHEALTHY${NC}"
    fi
}

show_metrics() {
    log "Collecting pipeline metrics..."
    
    source "$PROJECT_ROOT/venv/bin/activate"
    
    echo -e "\n${BLUE}Pipeline Metrics:${NC}"
    
    # Get metrics from Prometheus
    METRICS_ENDPOINT="http://localhost:9090/api/v1/query"
    
    # Pipeline runs
    PIPELINE_RUNS=$(curl -s "$METRICS_ENDPOINT" --data-urlencode "query=pipeline_runs_total" | jq -r '.data.result[0].value[1] // "0"')
    echo -e "Total Pipeline Runs: ${GREEN}$PIPELINE_RUNS${NC}"
    
    # Pipeline failures
    PIPELINE_FAILURES=$(curl -s "$METRICS_ENDPOINT" --data-urlencode "query=pipeline_failures_total" | jq -r '.data.result[0].value[1] // "0"')
    echo -e "Total Pipeline Failures: ${RED}$PIPELINE_FAILURES${NC}"
    
    # Data volume
    DATA_VOLUME=$(curl -s "$METRICS_ENDPOINT" --data-urlencode "query=pipeline_data_volume_bytes" | jq -r '.data.result[0].value[1] // "0"')
    echo -e "Data Volume Processed: ${BLUE}$(numfmt --to=iec $DATA_VOLUME)${NC}"
    
    # Success rate
    if [ "$PIPELINE_RUNS" -gt 0 ]; then
        SUCCESS_RATE=$(echo "scale=2; (1 - $PIPELINE_FAILURES / $PIPELINE_RUNS) * 100" | bc)
        echo -e "Success Rate: ${GREEN}$SUCCESS_RATE%${NC}"
    fi
    
    echo -e "\n${BLUE}Database Metrics:${NC}"
    
    # Get database metrics
    python << EOF
import psycopg2
import sys

try:
    conn = psycopg2.connect('postgresql://etl_user:etl_password@localhost:5432/etl_pipeline')
    cursor = conn.cursor()
    
    # Total records
    cursor.execute("SELECT COUNT(*) FROM processed_events")
    total_records = cursor.fetchone()[0]
    print(f"Total Processed Records: {total_records:,}")
    
    # Records by date
    cursor.execute("""
        SELECT DATE(processed_at), COUNT(*) 
        FROM processed_events 
        WHERE processed_at >= CURRENT_DATE - INTERVAL '7 days'
        GROUP BY DATE(processed_at) 
        ORDER BY DATE(processed_at) DESC
    """)
    print("\nRecords processed in last 7 days:")
    for date, count in cursor.fetchall():
        print(f"  {date}: {count:,}")
    
    # Pipeline run status
    cursor.execute("""
        SELECT status, COUNT(*) 
        FROM pipeline_metrics 
        WHERE run_date >= CURRENT_DATE - INTERVAL '7 days'
        GROUP BY status
    """)
    print("\nPipeline runs by status (last 7 days):")
    for status, count in cursor.fetchall():
        print(f"  {status}: {count}")
    
    cursor.close()
    conn.close()
    
except Exception as e:
    print(f"Error querying database: {e}")
    sys.exit(1)
EOF
}

show_logs() {
    local SERVICE=${1:-all}
    local LINES=${2:-50}
    
    log "Showing logs for: $SERVICE (last $LINES lines)"
    
    cd "$PROJECT_ROOT"
    
    case "$SERVICE" in
        "app"|"application")
            docker-compose logs --tail="$LINES" etl-pipeline
            ;;
        "db"|"database")
            docker-compose logs --tail="$LINES" postgres
            ;;
        "redis")
            docker-compose logs --tail="$LINES" redis
            ;;
        "prometheus")
            docker-compose logs --tail="$LINES" prometheus
            ;;
        "grafana")
            docker-compose logs --tail="$LINES" grafana
            ;;
        "all")
            docker-compose logs --tail="$LINES"
            ;;
        *)
            docker-compose logs --tail="$LINES" "$SERVICE"
            ;;
    esac
}

run_health_check() {
    log "Running comprehensive health check..."
    
    cd "$PROJECT_ROOT"
    
    # System resources
    echo -e "\n${BLUE}System Resources:${NC}"
    echo "CPU Usage: $(top -bn1 | grep "Cpu(s)" | awk '{print $2}')%"
    echo "Memory Usage: $(free -h | awk '/^Mem:/ {print $3 "/" $2}')"
    echo "Disk Usage: $(df -h / | awk 'NR==2 {print $3 "/" $2 " (" $5 ")"}')"
    
    # Docker resources
    echo -e "\n${BLUE}Docker Resources:${NC}"
    docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}\t{{.BlockIO}}"
    
    # Service status
    check_services
    
    # Pipeline specific checks
    echo -e "\n${BLUE}Pipeline Specific Checks:${NC}"
    
    # Check if pipeline is processing data
    if curl -s http://localhost:8080/health | grep -q "healthy"; then
        echo -e "Pipeline Health: ${GREEN}HEALTHY${NC}"
    else
        echo -e "Pipeline Health: ${RED}UNHEALTHY${NC}"
    fi
    
    # Check for recent errors in logs
    RECENT_ERRORS=$(docker-compose logs etl-pipeline --tail=100 | grep -i "error\|exception" | wc -l)
    if [ "$RECENT_ERRORS" -gt 0 ]; then
        echo -e "Recent Errors in Logs: ${RED}$RECENT_ERRORS${NC}"
    else
        echo -e "Recent Errors in Logs: ${GREEN}0${NC}"
    fi
}

run_tests() {
    local TEST_TYPE=${1:-all}
    
    log "Running tests: $TEST_TYPE"
    
    source "$PROJECT_ROOT/venv/bin/activate"
    
    case "$TEST_TYPE" in
        "unit")
            python -m pytest tests/unit/ -v
            ;;
        "integration")
            python -m pytest tests/integration/ -v
            ;;
        "e2e")
            python -m pytest tests/e2e/ -v
            ;;
        "all")
            python -m pytest tests/ -v
            ;;
        *)
            python -m pytest tests/ -v -k "$TEST_TYPE"
            ;;
    esac
}

backup_data() {
    local BACKUP_TYPE=${1:-full}
    
    log "Creating $BACKUP_TYPE backup..."
    
    TIMESTAMP=$(date +'%Y%m%d_%H%M%S')
    BACKUP_DIR="$PROJECT_ROOT/backups/$TIMESTAMP"
    mkdir -p "$BACKUP_DIR"
    
    cd "$PROJECT_ROOT"
    
    case "$BACKUP_TYPE" in
        "full")
            # Backup PostgreSQL
            log "Backing up PostgreSQL..."
            docker-compose exec postgres pg_dump -U etl_user etl_pipeline | gzip > "$BACKUP_DIR/etl_pipeline.sql.gz"
            
            # Backup Redis
            log "Backing up Redis..."
            docker-compose exec redis redis-cli SAVE
            docker cp "$(docker-compose ps -q redis)":/data/dump.rdb "$BACKUP_DIR/redis_dump.rdb"
            
            # Backup configuration
            tar -czf "$BACKUP_DIR/config.tar.gz" config/
            ;;
        "db"|"database")
            docker-compose exec postgres pg_dump -U etl_user etl_pipeline | gzip > "$BACKUP_DIR/etl_pipeline.sql.gz"
            ;;
        "config")
            tar -czf "$BACKUP_DIR/config.tar.gz" config/ scripts/
            ;;
        *)
            error "Invalid backup type: $BACKUP_TYPE"
            return 1
            ;;
    esac
    
    log "Backup completed: $BACKUP_DIR"
    du -h "$BACKUP_DIR"/*
}

show_help() {
    echo -e "${BLUE}ETL Pipeline Monitoring Script${NC}"
    echo
    echo "Usage: $0 [command] [options]"
    echo
    echo "Commands:"
    echo "  status          Show service status and health"
    echo "  metrics         Show pipeline metrics and statistics"
    echo "  logs [service]  Show logs for specific service (default: all)"
    echo "  health          Run comprehensive health check"
    echo "  test [type]     Run tests (unit, integration, e2e, all)"
    echo "  backup [type]   Create backup (full, db, config)"
    echo "  help            Show this help message"
    echo
    echo "Examples:"
    echo "  $0 status"
    echo "  $0 logs app"
    echo "  $0 test integration"
    echo "  $0 backup full"
}

main() {
    local COMMAND=${1:-status}
    
    case "$COMMAND" in
        "status")
            check_services
            ;;
        "metrics")
            show_metrics
            ;;
        "logs")
            show_logs "$2" "$3"
            ;;
        "health")
            run_health_check
            ;;
        "test")
            run_tests "$2"
            ;;
        "backup")
            backup_data "$2"
            ;;
        "help"|"-h"|"--help")
            show_help
            ;;
        *)
            error "Unknown command: $COMMAND"
            show_help
            exit 1
            ;;
    esac
}

main "$@"
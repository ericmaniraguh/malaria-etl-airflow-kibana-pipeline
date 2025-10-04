#!/bin/bash

# ====================================================================
# Malaria Data Pipeline Startup Script
# Integrates your existing working Airflow setup with ELK and pgAdmin
# ====================================================================

set -e

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_status() { echo -e "${GREEN}[INFO]${NC} $1"; }
print_warning() { echo -e "${YELLOW}[WARNING]${NC} $1"; }
print_error() { echo -e "${RED}[ERROR]${NC} $1"; }
print_header() { echo -e "${BLUE}[STEP]${NC} $1"; }

echo " Starting Malaria Data Pipeline with ELK Stack Integration"
echo "============================================================="

# Check if Docker is running
check_docker() {
    print_header "Checking Docker environment..."
    
    if ! docker info >/dev/null 2>&1; then
        print_error "Docker is not running. Please start Docker first."
        exit 1
    fi
    
    print_status "Docker is running"
}

# Create necessary directories for your malaria pipeline
create_directories() {
    print_header "Creating directory structure for malaria pipeline..."
    
    # Main directories
    mkdir -p {dags,logs,plugins,config,scripts,data}
    
    # ELK data directories
    mkdir -p {elasticsearch-data,kibana-data,pgladmin-data}
    
    # Malaria-specific plugin structure (based on your files)
    mkdir -p plugins/malaria_operators
    mkdir -p plugins/malaria_config
    mkdir -p plugins/malaria_utils
    
    # Create __init__.py files for Python packages
    touch plugins/__init__.py
    touch plugins/malaria_operators/__init__.py
    touch plugins/malaria_config/__init__.py
    touch plugins/malaria_utils/__init__.py
    
    print_status "Directory structure created"
}

# Validate environment and existing files
validate_environment() {
    print_header "Validating malaria pipeline environment..."
    
    # Check if .env exists
    if [ ! -f ".env" ]; then
        print_warning ".env file not found. Please create it with your database credentials."
        print_status "Example .env content:"
        echo "STAGING_DB_HOST=host.docker.internal"
        echo "STAGING_DB_NAME=data_pipeline_hc_staging_db"
        echo "STAGING_DB_USER=postgres"
        echo "STAGING_DB_PASSWORD=admin"
        echo "STAGING_DB_PORT=5433"
        echo "ELASTICSEARCH_PASSWORD=rFla3RMTj*Z1xBgkze4i"
    fi
    
    # Check for your main DAG file
    if [ -f "dags/health_centre_data_malaria_pipeline.py" ]; then
        print_status "Found malaria pipeline DAG"
    else
        print_warning "Malaria pipeline DAG not found in dags/ directory"
    fi
    
    # Check for plugin files
    malaria_plugins=(
        "plugins/malaria_operators/postgres_extractor.py"
        "plugins/malaria_operators/data_transformer.py"
        "plugins/malaria_operators/elasticsearch_loader.py"
        "plugins/malaria_operators/data_verifier.py"
        "plugins/malaria_config/database_config.py"
        "plugins/malaria_config/table_config.py"
    )
    
    for plugin in "${malaria_plugins[@]}"; do
        if [ -f "$plugin" ]; then
            print_status "Found: $plugin"
        else
            print_warning "Missing: $plugin"
        fi
    done
}

# Set proper permissions
set_permissions() {
    print_header "Setting up permissions..."
    
    # Set Airflow permissions
    if command -v sudo >/dev/null 2>&1; then
        sudo chown -R 50000:0 dags logs plugins config scripts data 2>/dev/null || {
            print_warning "Could not set Airflow permissions with sudo"
        }
        
        # Set ELK permissions
        sudo chown -R 1000:1000 elasticsearch-data kibana-data 2>/dev/null || {
            print_warning "Could not set ELK permissions"
        }
        
        # Set pgAdmin permissions
        sudo chown -R 5050:5050 pgladmin-data 2>/dev/null || {
            print_warning "Could not set pgAdmin permissions"
        }
    else
        print_warning "sudo not available. You may need to set permissions manually."
    fi
    
    print_status "Permissions configured"
}

# Start services in the correct order
start_services() {
    print_header "Starting services..."
    
    # Stop any existing services
    print_status "Stopping any existing services..."
    docker-compose down 2>/dev/null || true
    
    # Start core infrastructure first
    print_status "Starting PostgreSQL and Redis..."
    docker-compose up -d postgres redis
    
    # Wait for core services
    print_status "Waiting for core services to be ready..."
    sleep 15
    
    # Start Elasticsearch
    print_status "Starting Elasticsearch..."
    docker-compose up -d elasticsearch
    
    # Wait for Elasticsearch
    print_status "Waiting for Elasticsearch to be ready..."
    sleep 30
    
    # Initialize Airflow
    print_status "Initializing Airflow database and user..."
    docker-compose up airflow-init
    
    # Start Airflow services
    print_status "Starting Airflow services..."
    docker-compose up -d airflow-webserver airflow-scheduler airflow-worker airflow-triggerer
    
    # Start Kibana and pgAdmin
    print_status "Starting Kibana and pgAdmin..."
    docker-compose up -d kibana pgladmin
    
    print_status "All services started!"
}

# Test connections to your external database and Elasticsearch
test_connections() {
    print_header "Testing connections..."
    
    # Wait for services to be fully ready
    sleep 20
    
    print_status "Testing Airflow webserver..."
    if curl -s http://localhost:8080/health >/dev/null; then
        print_status " Airflow webserver is healthy"
    else
        print_warning " Airflow webserver may not be ready yet"
    fi
    
    print_status "Testing Elasticsearch..."
    if curl -s -u elastic:${ELASTICSEARCH_PASSWORD:-rFla3RMTj*Z1xBgkze4i} http://localhost:9200/_cluster/health >/dev/null; then
        print_status " Elasticsearch is healthy"
    else
        print_warning " Elasticsearch may not be ready yet"
    fi
    
    print_status "Testing Kibana..."
    if curl -s http://localhost:5601/api/status >/dev/null; then
        print_status " Kibana is healthy"
    else
        print_warning " Kibana may not be ready yet"
    fi
    
    print_status "Testing pgAdmin..."
    if curl -s http://localhost:5050 >/dev/null; then
        print_status " pgAdmin is healthy"
    else
        print_warning " pgAdmin may not be ready yet"
    fi
}

# Print access information
print_access_info() {
    print_header " Malaria Data Pipeline Setup Complete!"
    
    echo ""
    echo "=========================================="
    echo "SERVICE ACCESS INFORMATION"
    echo "=========================================="
    echo ""
    echo " Airflow Web UI:"
    echo "   URL: http://localhost:8080"
    echo "   Username: admin"
    echo "   Password: admin123"
    echo ""
    echo " Kibana (for viewing malaria data):"
    echo "   URL: http://localhost:5601"
    echo "   Username: elastic"
    echo "   Password: ${ELASTICSEARCH_PASSWORD:-rFla3RMTj*Z1xBgkze4i}"
    echo ""
    echo " pgAdmin (PostgreSQL management):"
    echo "   URL: http://localhost:5050"
    echo "   Email: ${PGLADMIN_DEFAULT_EMAIL:-admin@admin.com}"
    echo "   Password: ${PGLADMIN_DEFAULT_PASSWORD:-admin}"
    echo ""
    echo " Elasticsearch API:"
    echo "   URL: http://localhost:9200"
    echo "   Username: elastic"
    echo "   Password: ${ELASTICSEARCH_PASSWORD:-rFla3RMTj*Z1xBgkze4i}"
    echo ""
    echo "=========================================="
    echo "CONNECTING TO YOUR EXTERNAL DATABASE"
    echo "=========================================="
    echo ""
    echo " pgAdmin Connection Details:"
    echo "   Host: host.docker.internal"
    echo "   Port: ${STAGING_DB_PORT:-5433}"
    echo "   Database: ${STAGING_DB_NAME:-data_pipeline_hc_staging_db}"
    echo "   Username: ${STAGING_DB_USER:-postgres}"
    echo "   Password: ${STAGING_DB_PASSWORD:-admin}"
    echo ""
    echo "=========================================="
    echo "RUNNING YOUR MALARIA PIPELINE"
    echo "=========================================="
    echo ""
    echo "1.  Go to Airflow: http://localhost:8080"
    echo "2.  Find the 'malaria_data_pipeline' DAG"
    echo "3.  Turn on the DAG and trigger it manually"
    echo "4.  View results in Kibana: http://localhost:5601"
    echo "5.  Manage database in pgAdmin: http://localhost:5050"
    echo ""
    echo "=========================================="
    echo "USEFUL COMMANDS"
    echo "=========================================="
    echo ""
    echo " View service status:"
    echo "   docker-compose ps"
    echo ""
    echo " View malaria pipeline logs:"
    echo "   docker-compose logs -f airflow-scheduler"
    echo "   docker-compose logs -f airflow-worker"
    echo ""
    echo " Restart services:"
    echo "   docker-compose restart [service-name]"
    echo ""
    echo " Stop all services:"
    echo "   docker-compose down"
    echo ""
    echo " Start Flower (Celery monitoring):"
    echo "   docker-compose --profile flower up -d"
    echo "   Access at: http://localhost:5555"
    echo ""
    print_status "Ready to process malaria data! "
}

# Main execution
main() {
    check_docker
    create_directories
    validate_environment
    set_permissions
    start_services
    test_connections
    print_access_info
}

# Run the script
main "$@"
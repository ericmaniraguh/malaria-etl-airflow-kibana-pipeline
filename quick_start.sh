#!/bin/bash

# Quick Start Script for Apache Airflow Docker Setup (Windows Compatible)
set -e

echo "��� Apache Airflow Docker Quick Start (Windows)"
echo "=============================================="
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker Desktop and try again."
    exit 1
fi

# Check if Docker Compose is available
if ! command -v docker-compose &> /dev/null && ! command -v docker &> /dev/null; then
    echo "❌ Docker Compose is not available. Please ensure Docker Desktop is installed."
    exit 1
fi

# Create .env file if it doesn't exist
if [ ! -f ".env" ]; then
    echo " Creating .env file..."
    echo "AIRFLOW_UID=50000" > .env
    echo "AIRFLOW_GID=0" >> .env
fi

# Create necessary directories with proper permissions
echo "��� Ensuring directory structure..."
mkdir -p dags logs plugins config scripts data
mkdir -p logs/scheduler logs/webserver logs/worker

echo "��� Starting Docker services..."
echo "This may take several minutes on first run..."
echo ""

# Start the services
docker-compose up -d

echo ""
echo " Waiting for services to be ready..."
echo "This can take 3-5 minutes for initial database setup..."

# Simple wait loop
sleep 30
echo "Checking service status..."

docker-compose ps

echo ""
echo "��� Airflow services are starting!"
echo ""
echo "��� Access Information:"
echo "   Airflow Web UI: http://localhost:8080"
echo "   Username: admin"
echo "   Password: admin123"
echo ""
echo "��� Check service status: docker-compose ps"
echo "��� View logs: docker-compose logs -f airflow-webserver"
echo "��� Stop services: docker-compose down"
echo ""
echo " Please wait 2-3 more minutes for full initialization..."

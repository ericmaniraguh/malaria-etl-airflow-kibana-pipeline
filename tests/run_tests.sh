#!/bin/bash
# Simple test runner and verification script

echo "========================================"
echo "MALARIA PIPELINE TEST RUNNER"
echo "========================================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    local color=$1
    local message=$2
    echo -e "${color}${message}${NC}"
}

# Check if we're in the right directory
if [ ! -d "tests" ] || [ ! -d "plugins" ]; then
    print_status $RED "Error: Please run this script from the project root directory"
    print_status $YELLOW "Expected structure:"
    print_status $YELLOW "  - tests/ directory"
    print_status $YELLOW "  - plugins/ directory"
    exit 1
fi

print_status $BLUE "Step 1: Checking Python environment..."
python --version
if [ $? -ne 0 ]; then
    print_status $RED "Python not found!"
    exit 1
fi

print_status $BLUE "Step 2: Checking pytest installation..."
python -m pytest --version
if [ $? -ne 0 ]; then
    print_status $RED "Pytest not found! Install with: pip install pytest"
    exit 1
fi

print_status $BLUE "Step 3: Running database config tests..."
python -m pytest tests/test_database_config.py -v
if [ $? -eq 0 ]; then
    print_status $GREEN "✓ Database config tests PASSED"
else
    print_status $RED "✗ Database config tests FAILED"
fi

print_status $BLUE "Step 4: Running postgres extractor tests..."
python -m pytest tests/test_postgres_extractor.py -v
if [ $? -eq 0 ]; then
    print_status $GREEN "✓ Postgres extractor tests PASSED"
else
    print_status $RED "✗ Postgres extractor tests FAILED"
fi

print_status $BLUE "Step 5: Running data transformer tests..."
python -m pytest tests/test_data_transformer.py -v
if [ $? -eq 0 ]; then
    print_status $GREEN "✓ Data transformer tests PASSED"
else
    print_status $RED "✗ Data transformer tests FAILED"
fi

print_status $BLUE "Step 6: Running ALL tests together..."
python -m pytest tests/ -v
if [ $? -eq 0 ]; then
    print_status $GREEN "🎉 ALL TESTS PASSED!"
else
    print_status $YELLOW "Some tests failed. Check output above."
fi

print_status $BLUE "Step 7: Running tests with coverage (if available)..."
coverage run -m pytest tests/ 2>/dev/null
if [ $? -eq 0 ]; then
    print_status $GREEN "✓ Coverage analysis completed"
    coverage report
    coverage html 2>/dev/null
    if [ -d "htmlcov" ]; then
        print_status $GREEN "✓ HTML coverage report generated in htmlcov/"
    fi
else
    print_status $YELLOW "Coverage not available (install with: pip install coverage)"
fi

print_status $BLUE "========================================"
print_status $GREEN "Test run completed!"
print_status $BLUE "========================================"
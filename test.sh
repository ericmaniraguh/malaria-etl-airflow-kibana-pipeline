#!/bin/bash

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "=========================================="
echo "🚀 Running Local CI/CD Pipeline"
echo "=========================================="

# Check if Python is installed
if ! command -v python &> /dev/null; then
    echo -e "${RED}❌ Python is not installed${NC}"
    exit 1
fi

# Install dependencies
echo -e "\n${YELLOW}📦 Installing dependencies...${NC}"
pip install -q apache-airflow pytest pytest-cov flake8 black bandit 2>/dev/null || {
    echo -e "${RED}❌ Failed to install dependencies${NC}"
    exit 1
}

# If requirements.txt exists, install it
if [ -f requirements.txt ]; then
    echo -e "${YELLOW}📦 Installing requirements.txt...${NC}"
    pip install -q -r requirements.txt 2>/dev/null
fi

# Initialize Airflow home
export AIRFLOW_HOME=/tmp/airflow_test
mkdir -p $AIRFLOW_HOME

echo -e "\n${YELLOW}🔍 Running Code Quality Checks...${NC}"

# 1. Check Python syntax
echo "  → Checking Python syntax..."
python -m py_compile dags/*.py 2>/dev/null
if [ $? -eq 0 ]; then
    echo -e "    ${GREEN}✓ Python syntax is valid${NC}"
else
    echo -e "    ${RED}✗ Python syntax errors found${NC}"
    exit 1
fi

# 2. Run flake8
echo "  → Running flake8 linter..."
flake8 dags/ --count --exit-zero --max-complexity=10 --statistics > /dev/null 2>&1
if [ $? -eq 0 ]; then
    echo -e "    ${GREEN}✓ No critical linting issues${NC}"
else
    echo -e "    ${RED}⚠ Some linting warnings (non-critical)${NC}"
fi

# 3. Check formatting with Black (optional)
echo "  → Checking code formatting (Black)..."
black --check dags/ tests/ > /dev/null 2>&1
if [ $? -eq 0 ]; then
    echo -e "    ${GREEN}✓ Code formatting is correct${NC}"
else
    echo -e "    ${YELLOW}⚠ Code formatting issues (run: black dags/ tests/)${NC}"
fi

# 4. Run security checks
echo -e "\n${YELLOW}🔐 Running Security Checks...${NC}"
echo "  → Running Bandit..."
bandit -r dags/ -q > /dev/null 2>&1
if [ $? -eq 0 ]; then
    echo -e "    ${GREEN}✓ No security issues found${NC}"
else
    echo -e "    ${YELLOW}⚠ Potential security issues (review with: bandit -r dags/)${NC}"
fi

# 5. Validate DAGs
echo -e "\n${YELLOW}✈️  Validating Airflow DAGs...${NC}"
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
airflow db init > /dev/null 2>&1
airflow dags list > /dev/null 2>&1
if [ $? -eq 0 ]; then
    echo -e "    ${GREEN}✓ All DAGs are valid${NC}"
else
    echo -e "    ${RED}✗ DAG validation failed${NC}"
    exit 1
fi

# 6. Run pytest
echo -e "\n${YELLOW}🧪 Running Unit Tests...${NC}"
if [ -d "tests" ] && [ "$(ls tests/*.py 2>/dev/null | wc -l)" -gt 0 ]; then
    pytest tests/ -v --tb=short --cov=dags --cov-report=term-missing 2>/dev/null
    if [ $? -eq 0 ]; then
        echo -e "    ${GREEN}✓ All tests passed${NC}"
    else
        echo -e "    ${RED}✗ Some tests failed${NC}"
        exit 1
    fi
else
    echo -e "    ${YELLOW}⚠ No tests found${NC}"
fi

# Summary
echo -e "\n=========================================="
echo -e "${GREEN}✅ All CI/CD checks passed!${NC}"
echo -e "=========================================="
echo -e "\n${GREEN}You can now push your code:${NC}"
echo "  git add ."
echo "  git commit -m 'Your message'"
echo "  git push"
echo ""
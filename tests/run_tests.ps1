# Windows PowerShell Test Runner for Malaria Pipeline
# Run this with: powershell -ExecutionPolicy Bypass -File run_tests.ps1

Write-Host "========================================" -ForegroundColor Blue
Write-Host "MALARIA PIPELINE TEST RUNNER (Windows)" -ForegroundColor Blue  
Write-Host "========================================" -ForegroundColor Blue

# Check if we're in the right directory
if (-not (Test-Path "tests") -or -not (Test-Path "plugins")) {
    Write-Host "Error: Please run this script from the project root directory" -ForegroundColor Red
    Write-Host "Expected structure:" -ForegroundColor Yellow
    Write-Host "  - tests/ directory" -ForegroundColor Yellow
    Write-Host "  - plugins/ directory" -ForegroundColor Yellow
    exit 1
}

Write-Host "Step 1: Checking Python environment..." -ForegroundColor Cyan
python --version
if ($LASTEXITCODE -ne 0) {
    Write-Host "Python not found!" -ForegroundColor Red
    exit 1
}

Write-Host "Step 2: Checking pytest installation..." -ForegroundColor Cyan
python -m pytest --version
if ($LASTEXITCODE -ne 0) {
    Write-Host "Pytest not found! Install with: pip install pytest" -ForegroundColor Red
    exit 1
}

Write-Host "Step 3: Running database config tests..." -ForegroundColor Cyan
python -m pytest tests/test_database_config.py -v
if ($LASTEXITCODE -eq 0) {
    Write-Host "✓ Database config tests PASSED" -ForegroundColor Green
} else {
    Write-Host "✗ Database config tests FAILED" -ForegroundColor Red
}

Write-Host "Step 4: Running postgres extractor tests..." -ForegroundColor Cyan
python -m pytest tests/test_postgres_extractor.py -v
if ($LASTEXITCODE -eq 0) {
    Write-Host "✓ Postgres extractor tests PASSED" -ForegroundColor Green
} else {
    Write-Host "✗ Postgres extractor tests FAILED" -ForegroundColor Red
}

Write-Host "Step 5: Running data transformer tests..." -ForegroundColor Cyan
python -m pytest tests/test_data_transformer.py -v
if ($LASTEXITCODE -eq 0) {
    Write-Host "✓ Data transformer tests PASSED" -ForegroundColor Green
} else {
    Write-Host "✗ Data transformer tests FAILED" -ForegroundColor Red
}

Write-Host "Step 6: Running ALL tests together..." -ForegroundColor Cyan
python -m pytest tests/ -v
if ($LASTEXITCODE -eq 0) {
    Write-Host "🎉 ALL TESTS PASSED!" -ForegroundColor Green
} else {
    Write-Host "Some tests failed. Check output above." -ForegroundColor Yellow
}

Write-Host "Step 7: Running tests with coverage (if available)..." -ForegroundColor Cyan
coverage run -m pytest tests/ 2>$null
if ($LASTEXITCODE -eq 0) {
    Write-Host "✓ Coverage analysis completed" -ForegroundColor Green
    coverage report
    coverage html 2>$null
    if (Test-Path "htmlcov") {
        Write-Host "✓ HTML coverage report generated in htmlcov/" -ForegroundColor Green
    }
} else {
    Write-Host "Coverage not available (install with: pip install coverage)" -ForegroundColor Yellow
}

Write-Host "========================================" -ForegroundColor Blue
Write-Host "Test run completed!" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Blue
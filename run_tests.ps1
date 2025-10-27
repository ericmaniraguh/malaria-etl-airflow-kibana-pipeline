[flake8]
# Maximum line length before error
max-line-length = 127

# Maximum function complexity score before error
max-complexity = 10

# Directories/files to skip
exclude = 
    .git,                    # Git folder
    __pycache__,            # Python cache
    venv,                   # Virtual env
    .venv,                  # Virtual env
    env,                    # Virtual env
    .env,                   # Environment file
    .pytest_cache,          # Test cache
    .eggs,                  # Egg packages
    *.egg-info,             # Egg info
    .tox,                   # Tox test env
    build,                  # Build folder
    dist,                   # Distribution folder
    migrations,             # DB migrations
    htmlcov,                # Coverage reports
    .coverage,              # Coverage data
    airflow_home            # Airflow runtime

# Error codes to ignore (don't fail on these)
ignore = 
    E203,                   # Whitespace before colon
    W503                    # Line break before operator
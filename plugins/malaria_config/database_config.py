
# ======================================
# FILE: plugins/malaria_config/database_config.py
# ======================================
"""
Database connection configurations - FIXED
"""

import os

def get_postgres_config():
    """Get PostgreSQL connection parameters"""
    return {

        "host": os.getenv("STAGING_DB_HOST", "localhost"),
        "database": os.getenv("STAGING_DB_NAME", "malaria_db"),
        "user": os.getenv("STAGING_DB_USER", "postgres"),
        "password": os.getenv("STAGING_DB_PASSWORD", "admin"),
        "port": int(os.getenv("STAGING_DB_PORT", 5432)),
    }

def get_elasticsearch_config():
    """Get Elasticsearch connection parameters"""
    return {
        "host": os.getenv("ES_HOST", os.getenv("ELASTICSEARCH_HOST", "elasticsearch")),
        "port": int(os.getenv("ES_PORT", 9200)),
        "user": os.getenv("ES_USER", "elastic"),
        "password": os.getenv("ES_PASSWORD", os.getenv("ELASTICSEARCH_PASSWORD", "rFla3RMTj*Z1xBgkze4i"))
    }

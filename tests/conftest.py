"""
Pytest configuration and fixtures for malaria pipeline testing.
Provides reusable configs, mocks, and sample data for all test modules.
"""

import os
import sys
import tempfile
import pytest
from unittest.mock import MagicMock
from elasticsearch import Elasticsearch

# ----------------------------------------------------------------------
# PATH SETUP
# ----------------------------------------------------------------------
# Add the plugins directory to Python path so modules can be imported
current_dir = os.path.dirname(os.path.abspath(__file__))
plugins_dir = os.path.join(os.path.dirname(current_dir), "plugins")
sys.path.append(plugins_dir)

# ----------------------------------------------------------------------
# SAMPLE DATA (constants)
# ----------------------------------------------------------------------
SAMPLE_GENDER_DATA = [
    {"year": 2023, "gender": "Male", "positivity_rate": 0.15, "positive_cases": 150, "negative_cases": 850},
    {"year": 2023, "gender": "Female", "positivity_rate": 0.18, "positive_cases": 180, "negative_cases": 820},
    {"year": 2022, "gender": "Male", "positivity_rate": 0.12, "positive_cases": 120, "negative_cases": 880},
]

SAMPLE_RAW_DATA = [
    {"year": 2023, "month": 1, "village": "Kamabuye", "age_group": "5-14", "gender": "Male", "slide_status": "Positive"},
    {"year": 2023, "month": 1, "village": "Kamabuye", "age_group": "15-24", "gender": "Female", "slide_status": "Negative"},
    {"year": 2023, "month": 2, "village": "Nyanza", "age_group": "25-34", "gender": "Male", "slide_status": "Positive"},
]

SAMPLE_BOUNDARIES_DATA = [
    {
        "province_name": "Eastern Province",
        "district_name": "Bugesera",
        "sector_name": "Kamabuye",
        "mean_slope": 5.2,
        "geometry_geojson": '{"type":"Polygon","coordinates":[[[30.1,1.1],[30.2,1.1],[30.2,1.2],[30.1,1.2],[30.1,1.1]]]}',
        "centroid_lat": -1.15,
        "centroid_lon": 30.15,
    }
]

# ----------------------------------------------------------------------
# GLOBAL CLEANUP FIXTURE
# ----------------------------------------------------------------------
@pytest.fixture(autouse=True)
def cleanup_env(monkeypatch):
    """Clear DB/ES env vars before each test to avoid cross-test contamination."""
    for var in ["PG_HOST","PG_NAME","PG_USER","PG_PASS","PG_PORT",
                "ES_HOST","ES_PORT","ES_USER","ES_PASSWORD",
                "STAGING_DB_HOST","STAGING_DB_NAME","STAGING_DB_USER",
                "STAGING_DB_PASSWORD","STAGING_DB_PORT"]:
        monkeypatch.delenv(var, raising=False)

# ----------------------------------------------------------------------
# DATABASE FIXTURES
# ----------------------------------------------------------------------
@pytest.fixture
def mock_postgres_config():
    """Mock PostgreSQL configuration"""
    return {
        "host": "localhost",
        "database": "test_malaria_db",
        "user": "postgres",
        "password": "test",
        "port": 5432,
    }

@pytest.fixture
def mock_postgres_connection():
    """Mock PostgreSQL connection with cursor"""
    conn = MagicMock()
    conn.cursor.return_value = MagicMock()
    return conn

# ----------------------------------------------------------------------
# ELASTICSEARCH FIXTURES
# ----------------------------------------------------------------------
@pytest.fixture
def mock_elasticsearch_config():
    """Mock Elasticsearch configuration"""
    return {
        "host": "localhost",
        "port": 9200,
        "user": "elastic",
        "password": "test",
    }

@pytest.fixture
def mock_elasticsearch_client():
    """Mock Elasticsearch client"""
    mock_es = MagicMock(spec=Elasticsearch)
    mock_es.ping.return_value = True
    mock_es.indices.exists.return_value = False
    mock_es.indices.create.return_value = {"acknowledged": True}
    mock_es.count.return_value = {"count": 100}
    return mock_es

# ----------------------------------------------------------------------
# DATA FIXTURES (FACTORIES + SAMPLES)
# ----------------------------------------------------------------------
@pytest.fixture
def make_sample_table():
    """Factory for creating sample table-like structures"""
    def _make(alias="test_table", record_count=3, data=None, columns=None):
        return {
            "table_name": alias,
            "alias": alias,
            "description": f"Sample data for {alias}",
            "columns": columns or ["year", "gender", "positivity_rate"],
            "record_count": record_count,
            "data": data or SAMPLE_GENDER_DATA,
        }
    return _make

@pytest.fixture
def sample_extracted_data():
    """Sample extracted data (simulates raw DB extraction)"""
    return {
        "hc_data_gender_pos_by_year_bugesera_kamabuye": {
            "table_name": "hc_data_gender_pos_by_year_bugesera_kamabuye",
            "alias": "hc_data_gender_pos_by_year_bugesera_kamabuye",
            "description": "Gender-based positivity rates",
            "columns": ["year", "gender", "positivity_rate", "positive_cases", "negative_cases"],
            "record_count": 3,
            "data": SAMPLE_GENDER_DATA,
        },
        "hc_raw_bugesera_kamabuye": {
            "table_name": "hc_raw_bugesera_kamabuye",
            "alias": "hc_raw_bugesera_kamabuye",
            "description": "Raw test data",
            "columns": ["year", "month", "village", "age_group", "gender", "slide_status"],
            "record_count": 3,
            "data": SAMPLE_RAW_DATA,
        },
    }

@pytest.fixture
def sample_transformed_data():
    """Sample transformed data (simulates Elasticsearch transformation)"""
    return {
        "status": "success",
        "data": {
            "hc_data_gender_pos_by_year_bugesera_kamabuye": {
                "index_name": "malaria_hc_data_gender_pos_by_year_bugesera_kamabuye",
                "documents": [
                    {
                        "_index": "malaria_hc_data_gender_pos_by_year_bugesera_kamabuye",
                        "_id": "hc_data_gender_pos_by_year_bugesera_kamabuye_0",
                        "_source": {
                            "year": 2023,
                            "gender": "Male",
                            "positivity_rate": 0.15,
                            "positive_cases": 150,
                            "negative_cases": 850,
                            "@timestamp": "2023-09-22T10:00:00",
                            "table_alias": "hc_data_gender_pos_by_year_bugesera_kamabuye",
                        },
                    }
                ],
                "document_count": 1,
                "source_table": "hc_data_gender_pos_by_year_bugesera_kamabuye",
            }
        },
    }

# ----------------------------------------------------------------------
# ENV FILE FIXTURE
# ----------------------------------------------------------------------
@pytest.fixture
def temp_env_file():
    """Create temporary .env file for testing"""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".env", delete=False) as f:
        f.write(
            """PG_HOST=localhost
PG_NAME=test_db
PG_USER=postgres
PG_PASS=test
PG_PORT=5432
ES_HOST=localhost
ES_PORT=9200
ES_USER=elastic
ES_PASSWORD=test
"""
        )
        yield f.name
    os.unlink(f.name)

# ----------------------------------------------------------------------
# SIMPLE DATA FIXTURES (direct use of constants)
# ----------------------------------------------------------------------
@pytest.fixture
def gender_data_sample():
    return SAMPLE_GENDER_DATA

@pytest.fixture
def raw_data_sample():
    return SAMPLE_RAW_DATA

@pytest.fixture
def boundaries_data_sample():
    return SAMPLE_BOUNDARIES_DATA

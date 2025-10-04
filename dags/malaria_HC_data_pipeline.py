"""
Complete Fixed Malaria Data Pipeline DAG with Authentication
Version: 8.0 - Full working version with Elasticsearch authentication

Author: Data Engineering Team  
"""

import sys
import os
from datetime import timedelta, datetime, timezone
from typing import Dict, List, Any, Optional
import logging
from malaria_utils.data_cleaner import clean_geojson
from airflow.models import Variable
from table_config import discover_areas_from_database


# MODERN AIRFLOW IMPORTS
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
from airflow.exceptions import AirflowSkipException
import pendulum
# Dynamically discover all areas and their tables
from table_config import discover_areas_from_database, get_all_tables_for_area
            

# Elasticsearch imports
try:
    from elasticsearch import Elasticsearch
    from elasticsearch.helpers import bulk
    ELASTICSEARCH_AVAILABLE = True
except ImportError:
    ELASTICSEARCH_AVAILABLE = False
    logging.warning("Elasticsearch not available")

# Import table configuration
try:
    from table_config import (
        TARGET_TABLES, 
        get_all_tables, 
        get_all_views, 
        get_view_configurations,
        get_table_patterns
    )
    TABLE_CONFIG_AVAILABLE = True
    logging.info("Table configuration loaded successfully")
except ImportError:
    TABLE_CONFIG_AVAILABLE = False
    logging.error("table_config.py not found - using fallback configuration")

# Custom operators (optional)
try:
    from malaria_operators.postgres_extractor import extract_malaria_data
    from malaria_operators.data_transformer import transform_for_elasticsearch
    from malaria_operators.elasticsearch_loader import load_to_elasticsearch
    from malaria_operators.data_verifier import verify_data_loading
    CUSTOM_OPERATORS_AVAILABLE = True
except ImportError:
    CUSTOM_OPERATORS_AVAILABLE = False
    logging.info("Custom operators not available, using built-in implementations")

# =============================================================================
# CONFIGURATION
# =============================================================================

# Modern DAG defaults with pendulum
DEFAULT_ARGS = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "start_date": pendulum.today('UTC').add(days=-1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Configuration constants from environment variables and Airflow Variables
POSTGRES_CONN_ID = Variable.get("postgres_conn_id", "my_postgres")
ELASTICSEARCH_HOST = os.getenv('ELASTICSEARCH_HOST', Variable.get("elasticsearch_host", "host.docker.internal"))
ELASTICSEARCH_PORT = int(os.getenv('ELASTICSEARCH_PORT', Variable.get("elasticsearch_port", "9200")))
ELASTICSEARCH_USER = os.getenv('ELASTICSEARCH_USER', Variable.get("elasticsearch_user", "elastic"))
ELASTICSEARCH_PASSWORD = os.getenv('ELASTICSEARCH_PASSWORD', Variable.get("elasticsearch_password", ""))
NEW_DATA_WINDOW_MINUTES = int(Variable.get("new_data_window_minutes", "10"))
ENABLE_TESTING_MODE = Variable.get("enable_testing_mode", "true").lower() == "true"

# Dynamic configuration from table_config.py
if TABLE_CONFIG_AVAILABLE:
    # Use patterns from table configuration
    BASE_PATTERNS = get_table_patterns()
    VIEW_CONFIGURATIONS = get_view_configurations()
    EXPECTED_TABLES = {name: config['description'] for name, config in TARGET_TABLES.items()}
    
    logging.info(f"Loaded {len(BASE_PATTERNS)} table patterns from configuration")
    logging.info(f"Loaded {len(VIEW_CONFIGURATIONS)} view configurations")
    logging.info(f"Loaded {len(EXPECTED_TABLES)} expected tables/views")
else:
    # Fallback configuration
    BASE_PATTERNS = [
        "hc_data_gender_pos_by_year_%",
        "hc_data_monthly_positivity_%", 
        "hc_data_total_summary_%",
        "hc_data_village_pos_by_year_%",
        "hc_data_yearly_statist_%",
        "hc_raw_%",
        "rwanda_boundaries_%",
        "weather_%",
        "hc_api_%"
    ]
    VIEW_CONFIGURATIONS = {
        'village_comprehensive': {
            'view_name': 'hc_data_pos_per_village_with_geo_bugesera_kamabuye',
            'source_tables': {
                'malaria': 'hc_data_village_pos_by_year_bugesera_kamabuye',
                'boundaries': 'rwanda_boundaries_bugesera_kamabuye'
            },
            'view_sql': """
                SELECT 
                    m.year,
                    m.total_tests,
                    m.positive_cases,
                    m.negative_cases,
                    m.pos_rate,
                    m.village as original_village_name,
                    COALESCE(b.province_name, 'Unknown') as province_name,
                    COALESCE(b.district_name, 'Unknown') as district_name,
                    COALESCE(b.sector_name, 'Unknown') as sector_name,
                    COALESCE(b.cell_name, 'Unknown') as cell_name,
                    COALESCE(b.village_name, m.village) as village_name,
                    b.mean_slope,
                    b.geometry_geojson,
                    b.centroid_lat,
                    b.centroid_lon,
                    NOW() as updated_at
                FROM hc_data_village_pos_by_year_bugesera_kamabuye m
                LEFT JOIN rwanda_boundaries_bugesera_kamabuye b
                    ON LOWER(TRIM(m.village)) = LOWER(TRIM(b.village_name))
                ORDER BY m.year, m.village
            """,
            'description': 'Village malaria data with geographic information - always current data',
            'permissions': ['kibana_user', 'analyst_role', 'dashboard_user']
        }
    }
    EXPECTED_TABLES = {
        'hc_data_gender_pos_by_year_bugesera_kamabuye': 'Gender Positivity Data',
        'hc_raw_bugesera_kamabuye': 'Raw Health Data',
        'hc_data_village_pos_by_year_bugesera_kamabuye': 'Village Positivity Data',
        'hc_data_monthly_positivity_bugesera_kamabuye': 'Monthly Positivity',
        'rwanda_boundaries_bugesera_kamabuye': 'Geographic Boundaries',
        'hc_api_east_bugesera': 'API Data',
        'hc_data_yearly_statist_bugesera_kamabuye': 'Yearly Statistics',
        'weather_nyamata_and__prec_and_ruhuha_temp_no_district': 'Weather Data',
        'hc_data_total_summary_bugesera_kamabuye': 'Summary Data',
        'hc_data_pos_per_village_with_geo_bugesera_kamabuye': 'Comprehensive Village View'
    }

# Timestamp columns (priority order)
TIMESTAMP_COLUMNS = [ 'updated_at', 'created_at']

# =============================================================================
# UTILITY FUNCTIONS (OUTSIDE DAG)
# =============================================================================

def get_postgres_hook() -> PostgresHook:
    """Get PostgreSQL hook with error handling."""
    try:
        return PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    except Exception as e:
        logging.error(f"Failed to create PostgreSQL hook: {str(e)}")
        raise Exception(f"Failed to create PostgreSQL hook: {str(e)}")

def get_elasticsearch_client():
    """Create authenticated Elasticsearch client using environment variables."""
    
    logging.info(f"Attempting to connect to Elasticsearch at {ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}")
    logging.info(f"Using authentication with user: {ELASTICSEARCH_USER}")
    
    # Try different connection configurations
    connection_attempts = [
        # Attempt 1: With authentication
        {
            'hosts': [{'host': ELASTICSEARCH_HOST, 'port': ELASTICSEARCH_PORT, 'scheme': 'http'}],
            'basic_auth': (ELASTICSEARCH_USER, ELASTICSEARCH_PASSWORD),
            'verify_certs': False,
            'ssl_show_warn': False,
            'timeout': 30,
            'max_retries': 3,
            'retry_on_timeout': True
        },
        # Attempt 2: Without authentication (fallback)
        {
            'hosts': [{'host': ELASTICSEARCH_HOST, 'port': ELASTICSEARCH_PORT, 'scheme': 'http'}],
            'timeout': 30,
            'max_retries': 3,
            'retry_on_timeout': True
        },
        # Attempt 3: Try localhost as fallback
        {
            'hosts': [{'host': 'localhost', 'port': ELASTICSEARCH_PORT, 'scheme': 'http'}],
            'basic_auth': (ELASTICSEARCH_USER, ELASTICSEARCH_PASSWORD),
            'verify_certs': False,
            'timeout': 30
        },
        # Attempt 4: Try localhost without auth
        {
            'hosts': [{'host': 'localhost', 'port': ELASTICSEARCH_PORT, 'scheme': 'http'}],
            'timeout': 30
        }
    ]
    
    for i, config in enumerate(connection_attempts, 1):
        try:
            logging.info(f"Connection attempt {i}...")
            es = Elasticsearch(**config)
            
            # Test the connection
            if es.ping():
                logging.info(f"Successfully connected to Elasticsearch (attempt {i})")
                
                # Get cluster info to verify connection
                try:
                    info = es.info()
                    logging.info(f"Elasticsearch version: {info['version']['number']}")
                    logging.info(f"Cluster name: {info['cluster_name']}")
                except Exception as info_error:
                    logging.warning(f"Could not get cluster info: {info_error}")
                
                return es
            else:
                logging.warning(f"Ping failed for attempt {i}")
                
        except Exception as e:
            logging.warning(f"Connection attempt {i} failed: {e}")
            continue
    
    # If all attempts failed, provide diagnostic information
    raise ConnectionError(
        f"Could not connect to Elasticsearch after {len(connection_attempts)} attempts. "
        f"Host: {ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}, User: {ELASTICSEARCH_USER}. "
        "Check if Elasticsearch is running and credentials are correct."
    )

# =============================================================================
# DAG DEFINITION
# =============================================================================

@dag(
    dag_id="malaria_health_centre_data_pipeline_complete_fixed",
    default_args=DEFAULT_ARGS,
    description="Complete fixed ETL pipeline with Elasticsearch authentication",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "malaria", "postgresql", "elasticsearch", "authentication", "complete"],
    doc_md=__doc__,
)
def malaria_pipeline_complete_fixed():
    """
    Complete fixed malaria data pipeline with Elasticsearch authentication.
    
    Pipeline stages:
    1. Check for new data using table config
    2. Create/Update Views from config
    3. Extract data (tables + views) from config
    4. Transform data with proper datetime handling
    5. Load to Elasticsearch with authentication
    6. Verify loading with comprehensive checks
    """
        
    """This is your "smart gate" that ensures the pipeline only processes when there's actually new data to sync from PGAdmin to Elasticsearch."""


    @task(
        task_id="check_for_new_data",
        doc_md="Check for data changes across all areas dynamically"
    )
    def check_for_new_data() -> bool:
        """Check for data added/updated since last run - all areas."""
        logging.info("=" * 60)
        logging.info("CHECKING FOR NEW DATA - ALL AREAS")
        logging.info("=" * 60)
        
        if ENABLE_TESTING_MODE:
            logging.info("TESTING MODE ENABLED: Forcing pipeline to run")
            return True
        
        try:
            hook = get_postgres_hook()
            
            # Get last run time
            last_run_str = Variable.get("last_pipeline_run", default_var=None)
            
            if last_run_str:
                last_run = datetime.fromisoformat(last_run_str)
                logging.info(f"Last pipeline run: {last_run}")
            else:
                last_run = datetime.now(timezone.utc) - timedelta(hours=1)
                logging.info("First run - checking last hour of data")
            
  
            discovered_areas = discover_areas_from_database(hook)
            logging.info(f"Discovered areas: {discovered_areas}")
            
            total_new_records = 0
            changes_by_area = {}
            
            for area in discovered_areas:
                area_tables = get_all_tables_for_area(hook, area)
                logging.info(f"Checking {len(area_tables)} tables for area: {area}")
                
                for table_name, config in area_tables.items():
                    try:
                        timestamp_col = config.get('timestamp_column', 'created_at')
                        
                        # Check if timestamp column exists
                        col_check_sql = f"""
                            SELECT EXISTS (
                                SELECT FROM information_schema.columns 
                                WHERE table_name = '{table_name}' 
                                AND column_name = '{timestamp_col}'
                            )
                        """
                        if not hook.get_first(col_check_sql)[0]:
                            logging.warning(f"⚠ {table_name}: No {timestamp_col} column")
                            continue
                        
                        # Check for new records
                        new_records_sql = f"""
                            SELECT COUNT(*) FROM {table_name} 
                            WHERE {timestamp_col} > %s
                        """
                        count = hook.get_first(new_records_sql, parameters=[last_run])[0]
                        
                        if count > 0:
                            total_new_records += count
                            
                            if area not in changes_by_area:
                                changes_by_area[area] = 0
                            changes_by_area[area] += count
                            
                            logging.info(f"✓ {table_name}: {count} new records")
                            
                    except Exception as e:
                        logging.error(f"✗ Error checking {table_name}: {e}")
            
            logging.info("=" * 60)
            logging.info(f"Areas with changes: {list(changes_by_area.keys())}")
            for area, count in changes_by_area.items():
                logging.info(f"  - {area}: {count} new records")
            logging.info(f"Total new/updated records: {total_new_records}")
            logging.info("=" * 60)
            
            if total_new_records == 0:
                raise AirflowSkipException("No new data across any area since last run")
            
            return True
            
        except AirflowSkipException:
            raise
        except Exception as e:
            logging.error(f"Error in data detection: {e}")
            return True
    
    @task(
        task_id="create_or_update_views",
        doc_md="Create or update views using table configuration"
    )
    def create_or_update_views() -> Dict[str, Any]:
        """Create or update views using configuration."""

        hook = get_postgres_hook()
    
        discovered_areas = discover_areas_from_database(hook)
        logging.info(f"Processing {len(discovered_areas)} areas: {discovered_areas}")
        logging.info("=" * 60)
        logging.info("VIEW CREATION: Using table configuration")
        logging.info("=" * 60)
        
        try:
            hook = get_postgres_hook()
            view_results = {}
            
            # Get views from table configuration
            if TABLE_CONFIG_AVAILABLE:
                configured_views = get_all_views(hook)
                logging.info(f"Found {len(configured_views)} configured views")
                
                for view_name, config in configured_views.items():
                    if 'view_config' not in config:
                        logging.warning(f"View {view_name} missing view_config, skipping")
                        continue
                        
                    view_config = config['view_config']
                    logging.info(f"Processing configured view: {view_name}")
                    
                    try:
                        # Check source tables
                        source_tables_exist = True
                        missing_tables = []
                        
                        for table_type, table_name in view_config['source_tables'].items():
                            exists_query = f"""
                                SELECT EXISTS (
                                    SELECT FROM information_schema.tables 
                                    WHERE table_name = '{table_name}'
                                    AND table_schema = 'public'
                                )
                            """
                            table_exists = hook.get_first(exists_query)[0]
                            
                            if not table_exists:
                                source_tables_exist = False
                                missing_tables.append(table_name)
                        
                        if not source_tables_exist:
                            view_results[view_name] = {
                                'status': 'skipped',
                                'reason': f"Missing source tables: {', '.join(missing_tables)}",
                                'records_available': 0
                            }
                            continue
                        
                        # Create/replace view
                        drop_sql = f"DROP VIEW IF EXISTS {view_name} CASCADE"
                        hook.run(drop_sql)
                        
                        create_view_sql = f"""
                        CREATE VIEW {view_name} AS
                        {view_config['view_sql']};
                        """
                        
                        hook.run(create_view_sql)
                        logging.info(f"  ✓ View created: {view_name}")
                        
                        # Test view
                        count_result = hook.get_first(f"SELECT COUNT(*) FROM {view_name}")
                        record_count = count_result[0] if count_result else 0
                        
                        view_results[view_name] = {
                            'status': 'success',
                            'view_name': view_name,
                            'records_available': record_count,
                            'description': config['description'],
                            'updated_at': datetime.now(timezone.utc).isoformat(),
                            'source_type': 'view'
                        }
                        
                        logging.info(f"  ✓ SUCCESS: View {view_name} - {record_count} records")
                        
                    except Exception as view_error:
                        logging.error(f"  ✗ ERROR: Failed to create view {view_name}: {view_error}")
                        view_results[view_name] = {
                            'status': 'failed',
                            'error': str(view_error),
                            'records_available': 0
                        }
            
            # Also process legacy VIEW_CONFIGURATIONS
            for view_key, config in VIEW_CONFIGURATIONS.items():
                view_name = config['view_name']
                
                if view_name in view_results:
                    continue
                    
                try:
                    # Check source tables
                    source_tables_exist = True
                    missing_tables = []
                    
                    for table_type, table_name in config['source_tables'].items():
                        exists_query = f"""
                            SELECT EXISTS (
                                SELECT FROM information_schema.tables 
                                WHERE table_name = '{table_name}'
                                AND table_schema = 'public'
                            )
                        """
                        table_exists = hook.get_first(exists_query)[0]
                        if not table_exists:
                            source_tables_exist = False
                            missing_tables.append(table_name)
                    
                    if not source_tables_exist:
                        view_results[view_name] = {
                            'status': 'skipped',
                            'reason': f'Missing source tables: {", ".join(missing_tables)}',
                            'records_available': 0
                        }
                        continue
                    
                    # Create view
                    drop_sql = f"DROP VIEW IF EXISTS {view_name} CASCADE"
                    hook.run(drop_sql)
                    
                    create_view_sql = f"""
                    CREATE VIEW {view_name} AS
                    {config['view_sql']};
                    """
                    
                    hook.run(create_view_sql)
                    
                    # Test view
                    count_result = hook.get_first(f"SELECT COUNT(*) FROM {view_name}")
                    record_count = count_result[0] if count_result else 0
                    
                    view_results[view_name] = {
                        'status': 'success',
                        'view_name': view_name,
                        'records_available': record_count,
                        'description': config['description'],
                        'updated_at': datetime.now(timezone.utc).isoformat(),
                        'source': 'legacy_config'
                    }
                    
                    logging.info(f"  ✓ SUCCESS: Legacy view {view_name} - {record_count} records")
                    
                except Exception as view_error:
                    logging.error(f"  ✗ ERROR: Failed to create legacy view {view_name}: {view_error}")
                    view_results[view_name] = {
                        'status': 'failed',
                        'error': str(view_error),
                        'records_available': 0
                    }
            
            # Summary
            successful_views = sum(1 for r in view_results.values() if r['status'] == 'success')
            total_records = sum(r.get('records_available', 0) for r in view_results.values())
            
            logging.info("=" * 60)
            logging.info("VIEW OPERATIONS SUMMARY")
            logging.info("=" * 60)
            logging.info(f"Successful views: {successful_views}")
            logging.info(f"Total records available: {total_records}")
            logging.info("=" * 60)
            
            return {
                'total_views': len(view_results),
                'successful_views': successful_views,
                'total_records_available': total_records,
                'view_results': view_results
            }
            
        except Exception as e:
            logging.error(f"CRITICAL ERROR in view operations: {e}")
            raise

    @task(
        task_id="extract_malaria_data",
        doc_md="Extract malaria data with detailed failure logging"
    )
    def extract_data() -> Dict[str, Any]:
        """Extract malaria data with comprehensive logging."""
        
        hook = get_postgres_hook()
        discovered_areas = discover_areas_from_database(hook)
        
        logging.info("=" * 60)
        logging.info("DATA EXTRACTION WITH DIAGNOSTICS")
        logging.info("=" * 60)
        
        extracted_data = {}
        extraction_failures = []
        
        # Track expected vs actual
        expected_count = 0
        extracted_count = 0
        
        try:
            if TABLE_CONFIG_AVAILABLE:
                # FIX: Pass hook parameter
                configured_tables = get_all_tables(hook)  # ← ADD hook HERE
                expected_count += len(configured_tables)
                
                logging.info(f"Attempting to extract {len(configured_tables)} configured tables...")
                
                for table_name, config in configured_tables.items():
                    try:
                        exists_sql = f"""
                            SELECT EXISTS (
                                SELECT FROM information_schema.tables 
                                WHERE table_name = '{table_name}'
                                AND table_schema = 'public'
                            )
                        """
                        table_exists = hook.get_first(exists_sql)[0]
                        
                        if not table_exists:
                            extraction_failures.append({
                                'table': table_name,
                                'reason': 'Table does not exist in database',
                                'type': 'table'
                            })
                            logging.warning(f"  ⚠ SKIPPED: {table_name} - does not exist")
                            continue
                        
                        extract_sql = f"SELECT * FROM {table_name} LIMIT 1000"
                        records = hook.get_records(extract_sql)
                        
                        if not records:
                            extraction_failures.append({
                                'table': table_name,
                                'reason': 'Table exists but has no records',
                                'type': 'table'
                            })
                            logging.warning(f"  ⚠ EMPTY: {table_name} - 0 records")
                            continue
                        
                        # Get columns
                        if 'columns' in config and config['columns']:
                            columns = config['columns']
                        else:
                            columns_sql = """
                                SELECT column_name 
                                FROM information_schema.columns 
                                WHERE table_name = %s 
                                ORDER BY ordinal_position
                            """
                            columns_result = hook.get_records(columns_sql, parameters=[table_name])
                            columns = [col[0] for col in columns_result]
                        
                        extracted_data[table_name] = {
                            'columns': columns,
                            'data': records,
                            'row_count': len(records),
                            'source_type': 'table',
                            'alias': config.get('alias', table_name)
                        }
                        extracted_count += 1
                        logging.info(f"  ✓ SUCCESS: {table_name} - {len(records)} records")
                        
                    except Exception as table_error:
                        extraction_failures.append({
                            'table': table_name,
                            'reason': str(table_error),
                            'type': 'table'
                        })
                        logging.error(f"  ✗ ERROR: {table_name} - {table_error}")
                
                # Extract views - FIX: Pass hook parameter
                configured_views = get_all_views(hook)  # ← ADD hook HERE
                expected_count += len(configured_views)
                
                logging.info(f"\nAttempting to extract {len(configured_views)} configured views...")
                
                for view_name, config in configured_views.items():
                    try:
                        exists_sql = f"""
                            SELECT EXISTS (
                                SELECT FROM information_schema.views 
                                WHERE table_name = '{view_name}'
                                AND table_schema = 'public'
                            )
                        """
                        view_exists = hook.get_first(exists_sql)[0]
                        
                        if not view_exists:
                            extraction_failures.append({
                                'table': view_name,
                                'reason': 'View does not exist (may need to create it)',
                                'type': 'view'
                            })
                            logging.warning(f"  ⚠ SKIPPED: {view_name} - does not exist")
                            continue
                        
                        extract_sql = f"SELECT * FROM {view_name} LIMIT 1000"
                        records = hook.get_records(extract_sql)
                        
                        if not records:
                            extraction_failures.append({
                                'table': view_name,
                                'reason': 'View exists but returns no records',
                                'type': 'view'
                            })
                            logging.warning(f"  ⚠ EMPTY: {view_name} - 0 records")
                            continue
                        
                        # Get columns
                        if 'columns' in config and config['columns']:
                            columns = config['columns']
                        else:
                            columns_sql = f"""
                                SELECT column_name 
                                FROM information_schema.columns 
                                WHERE table_name = '{view_name}'
                                ORDER BY ordinal_position
                            """
                            columns_result = hook.get_records(columns_sql)
                            columns = [col[0] for col in columns_result]
                        
                        extracted_data[view_name] = {
                            'columns': columns,
                            'data': records,
                            'row_count': len(records),
                            'source_type': 'view',
                            'alias': config.get('alias', view_name)
                        }
                        extracted_count += 1
                        logging.info(f"  ✓ SUCCESS: {view_name} - {len(records)} records")
                        
                    except Exception as view_error:
                        extraction_failures.append({
                            'table': view_name,
                            'reason': str(view_error),
                            'type': 'view'
                        })
                        logging.error(f"  ✗ ERROR: {view_name} - {view_error}")
            
            # Summary with safe division
            logging.info("=" * 60)
            logging.info("EXTRACTION DIAGNOSTICS SUMMARY")
            logging.info("=" * 60)
            logging.info(f"Expected tables/views: {expected_count}")
            logging.info(f"Successfully extracted: {extracted_count}")
            logging.info(f"Failed/Missing: {len(extraction_failures)}")
            
            # FIX: Safe division
            if expected_count > 0:
                success_rate = (extracted_count / expected_count) * 100
                logging.info(f"Success rate: {success_rate:.1f}%")
            else:
                logging.warning("No tables/views expected - check your table_config.py")
                logging.info("Success rate: N/A")
            
            if extraction_failures:
                logging.info("\nFAILURE DETAILS:")
                for failure in extraction_failures:
                    logging.info(f"  - {failure['table']} ({failure['type']}): {failure['reason']}")
            
            logging.info("=" * 60)
            
            # Store failures in extracted_data for later analysis
            extracted_data['_extraction_metadata'] = {
                'expected_count': expected_count,
                'extracted_count': extracted_count,
                'failures': extraction_failures
            }
            
            return extracted_data
            
        except Exception as e:
            logging.error(f"Data extraction failed: {e}")
            raise


    @task(
    task_id="transform_for_elasticsearch", 
    doc_md="Transform data for Elasticsearch compatibility with geometry validation"
)
    def transform_data(data: Dict[str, Any]) -> Dict[str, Any]:
        """Transform extracted data for Elasticsearch with proper datetime and geometry handling."""
        logging.info("Starting data transformation with geometry validation...")
        
        if not data:
            logging.warning("No data received for transformation")
            return {}
        
        from decimal import Decimal
        import re
        
        def convert_to_iso_date(date_value):
            """Convert various date formats to ISO 8601 for Elasticsearch."""
            if date_value is None:
                return None
            
            # Already a datetime object
            if isinstance(date_value, datetime):
                if date_value.tzinfo is None:
                    date_value = date_value.replace(tzinfo=timezone.utc)
                return date_value.isoformat()
            
            # String conversion
            if isinstance(date_value, str):
                date_value = date_value.strip()
                
                try:
                    # Pattern 1: 'YYYY-MM-DD HH:MM' (without seconds)
                    if re.match(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$', date_value):
                        dt = datetime.strptime(date_value, '%Y-%m-%d %H:%M')
                        return dt.replace(tzinfo=timezone.utc).isoformat()
                    
                    # Pattern 2: 'YYYY-MM-DD HH:MM:SS' (with seconds)
                    elif re.match(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$', date_value):
                        dt = datetime.strptime(date_value, '%Y-%m-%d %H:%M:%S')
                        return dt.replace(tzinfo=timezone.utc).isoformat()
                    
                    # Pattern 3: Already ISO format
                    elif 'T' in date_value:
                        dt = datetime.fromisoformat(date_value.replace('Z', '+00:00'))
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        return dt.isoformat()
                    
                    # Pattern 4: Date only 'YYYY-MM-DD'
                    elif re.match(r'^\d{4}-\d{2}-\d{2}$', date_value):
                        dt = datetime.strptime(date_value, '%Y-%m-%d')
                        return dt.replace(tzinfo=timezone.utc).isoformat()
                    
                    else:
                        logging.warning(f"Unexpected date format: {date_value}")
                        return None
                        
                except Exception as e:
                    logging.warning(f"Failed to parse date '{date_value}': {e}")
                    return None
            
            # Date object
            if hasattr(date_value, 'isoformat'):
                try:
                    dt = datetime.combine(date_value, datetime.min.time())
                    return dt.replace(tzinfo=timezone.utc).isoformat()
                except:
                    pass
            
            logging.warning(f"Cannot convert date value of type {type(date_value)}: {date_value}")
            return None
        
        try:
            from malaria_utils.data_cleaner import clean_geojson, validate_geojson_for_elasticsearch
            
            transformed_data = {}
            geometry_stats = {
                'total_records': 0,
                'records_with_geometry': 0,
                'geometry_cleaned': 0,
                'geometry_invalid': 0,
                'geometry_errors': []
            }
            
            for table_name, table_data in data.items():
                # Skip metadata
                if table_name == '_extraction_metadata':
                    continue
                    
                transformed_records = []
                columns = table_data.get('columns', [])
                records = table_data.get('data', [])
                source_type = table_data.get('source_type', 'unknown')
                alias = table_data.get('alias', table_name)
                
                logging.info(f"Transforming {source_type} {table_name}: {len(records)} records")
                
                for record in records:
                    geometry_stats['total_records'] += 1
                    record_dict = dict(zip(columns, record))

                    # Add metadata
                    record_dict['@timestamp'] = datetime.now(timezone.utc).isoformat()
                    record_dict['source_table'] = table_name
                    record_dict['source_type'] = source_type
                    record_dict['table_alias'] = alias
                    record_dict['pipeline_run'] = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
                    record_dict['extraction_method'] = 'table_config' if TABLE_CONFIG_AVAILABLE else 'pattern_based'

                    # Process all fields
                    for key, value in list(record_dict.items()):
                        # Convert Decimal to float
                        if isinstance(value, Decimal):
                            record_dict[key] = float(value)
                        
                        # Keep None as None
                        elif value is None:
                            record_dict[key] = None

                    # Convert ALL date/timestamp fields
                    date_fields = ['created_at', 'updated_at', 'date', 'timestamp', 'extracted_at']
                    for field in date_fields:
                        if field in record_dict:
                            record_dict[field] = convert_to_iso_date(record_dict[field])

                    # Clean and validate geometry
                    if record_dict.get("geometry_geojson"):
                        geometry_stats['records_with_geometry'] += 1
                        original_geom = record_dict["geometry_geojson"]
                        
                        cleaned_geom = clean_geojson(original_geom)
                        
                        if cleaned_geom:
                            is_valid, error_msg = validate_geojson_for_elasticsearch(cleaned_geom)
                            
                            if is_valid:
                                record_dict["geometry_geojson"] = cleaned_geom
                                geometry_stats['geometry_cleaned'] += 1
                            else:
                                logging.warning(
                                    f"Invalid geometry in {table_name}, removing: {error_msg}"
                                )
                                record_dict["geometry_geojson"] = None
                                geometry_stats['geometry_invalid'] += 1
                                geometry_stats['geometry_errors'].append({
                                    'table': table_name,
                                    'error': error_msg,
                                    'original_type': type(original_geom).__name__
                                })
                        else:
                            logging.warning(f"Geometry cleaning failed in {table_name}, removing")
                            record_dict["geometry_geojson"] = None
                            geometry_stats['geometry_invalid'] += 1

                    transformed_records.append(record_dict)
                
                transformed_data[table_name] = transformed_records
                logging.info(
                    f"✓ Transformed {len(transformed_records)} records from {source_type} {table_name}"
                )
            
            # Log statistics
            logging.info("=" * 60)
            logging.info("TRANSFORMATION SUMMARY")
            logging.info("=" * 60)
            logging.info(f"Total records: {geometry_stats['total_records']}")
            logging.info(f"Records with geometry: {geometry_stats['records_with_geometry']}")
            logging.info(f"Successfully cleaned: {geometry_stats['geometry_cleaned']}")
            logging.info(f"Invalid/removed: {geometry_stats['geometry_invalid']}")
            logging.info("=" * 60)
            
            return transformed_data
            
        except Exception as e:
            logging.error(f"Data transformation failed: {e}")
            import traceback
            logging.error(traceback.format_exc())
            raise


    @task(
    task_id="diagnose_transformed_data",
    doc_md="Diagnose transformed data before loading to Elasticsearch"
    )
    def diagnose_transformed_data(data: Dict[str, Any]) -> Dict[str, Any]:
        """Diagnose the transformed data to identify potential issues."""
        logging.info("=" * 60)
        logging.info("DIAGNOSTIC INSPECTION OF TRANSFORMED DATA")
        logging.info("=" * 60)
        
        if not data:
            logging.error("No data received for diagnosis")
            return {"status": "no_data"}
        
        diagnostics = {}
        
        for table_name, records in data.items():
            logging.info(f"\nDiagnosing: {table_name}")
            logging.info(f"Total records: {len(records)}")
            
            if not records:
                diagnostics[table_name] = {"status": "empty"}
                continue
            
            # Sample first record
            sample_record = records[0]
            
            table_diag = {
                "record_count": len(records),
                "sample_keys": list(sample_record.keys()),
                "field_analysis": {},
                "geometry_analysis": {},
                "issues": []
            }
            
            # Analyze each field across all records
            for key in sample_record.keys():
                values = [r.get(key) for r in records]
                none_count = sum(1 for v in values if v is None)
                
                table_diag["field_analysis"][key] = {
                    "none_count": none_count,
                    "none_percentage": (none_count / len(records)) * 100,
                    "sample_type": type(sample_record[key]).__name__,
                    "sample_value": str(sample_record[key])[:100]
                }
            
            # Special analysis for geometry_geojson
            if "geometry_geojson" in sample_record:
                geom_values = [r.get("geometry_geojson") for r in records]
                
                geom_types = {}
                none_count = 0
                dict_count = 0
                valid_count = 0
                invalid_reasons = []
                
                for i, geom in enumerate(geom_values):
                    if geom is None:
                        none_count += 1
                    elif isinstance(geom, dict):
                        dict_count += 1
                        geom_type = geom.get("type", "unknown")
                        geom_types[geom_type] = geom_types.get(geom_type, 0) + 1
                        
                        # Validate structure
                        if "type" not in geom:
                            invalid_reasons.append(f"Record {i}: Missing 'type'")
                        elif "coordinates" not in geom:
                            invalid_reasons.append(f"Record {i}: Missing 'coordinates'")
                        else:
                            # Check coordinates structure
                            coords = geom["coordinates"]
                            if not coords:
                                invalid_reasons.append(f"Record {i}: Empty coordinates")
                            elif not isinstance(coords, list):
                                invalid_reasons.append(f"Record {i}: Coordinates not a list")
                            else:
                                valid_count += 1
                    else:
                        invalid_reasons.append(f"Record {i}: geometry is {type(geom)}, not dict")
                
                table_diag["geometry_analysis"] = {
                    "total_geometries": len(geom_values),
                    "none_count": none_count,
                    "dict_count": dict_count,
                    "valid_count": valid_count,
                    "geometry_types": geom_types,
                    "sample_geometry": str(geom_values[0])[:200] if geom_values else None,
                    "invalid_reasons": invalid_reasons[:10]  # First 10 issues
                }
                
                # Log geometry issues
                if invalid_reasons:
                    logging.error(f"Geometry issues found in {table_name}:")
                    for reason in invalid_reasons[:5]:
                        logging.error(f"  - {reason}")
            
            # Check for common issues
            required_fields = ["@timestamp", "source_table", "source_type"]
            for field in required_fields:
                if field not in sample_record:
                    table_diag["issues"].append(f"Missing required field: {field}")
            
            # Check numeric fields
            numeric_fields = ["year", "total_tests", "positive_cases", "negative_cases"]
            for field in numeric_fields:
                if field in sample_record:
                    values = [r.get(field) for r in records]
                    none_count = sum(1 for v in values if v is None)
                    if none_count > 0:
                        table_diag["issues"].append(
                            f"{field} has {none_count} null values ({(none_count/len(records)*100):.1f}%)"
                        )
            
            diagnostics[table_name] = table_diag
            
            # Summary logging
            logging.info(f"  Fields: {len(sample_record.keys())}")
            logging.info(f"  Geometry status: {table_diag['geometry_analysis'].get('valid_count', 0)}/{len(records)} valid")
            if table_diag["issues"]:
                logging.warning(f"  Issues found: {len(table_diag['issues'])}")
                for issue in table_diag["issues"]:
                    logging.warning(f"    - {issue}")
        
        logging.info("=" * 60)
        logging.info("DIAGNOSTIC COMPLETE")
        logging.info("=" * 60)
        
        return {
            "status": "complete",
            "diagnostics": diagnostics
        }

    @task(
    task_id="load_to_elasticsearch",
    doc_md="Load transformed data to Elasticsearch with detailed error logging"
    )
    def load_data(data: Dict[str, Any]) -> Dict[str, Any]:
        """Load data to Elasticsearch with detailed error tracking."""
        
        logging.info("Starting authenticated data loading to Elasticsearch...")

        if not data:
            logging.warning("No data received for loading")
            return {"status": "no_data", "records_loaded": 0}

        try:
            if not ELASTICSEARCH_AVAILABLE:
                raise Exception("Elasticsearch library not available")

            es = get_elasticsearch_client()
            
            loading_results = {}
            total_loaded = 0
            
            for table_name, records in data.items():
                if not records:
                    continue
                
                index_name = f"malaria_{table_name}"
                
                logging.info(f"Loading {len(records)} records to index: {index_name}")
                
                # Enhanced mapping with explicit handling
                mapping = {
                    "properties": {
                        "@timestamp": {"type": "date"},
                        "source_table": {"type": "keyword"},
                        "source_type": {"type": "keyword"},
                        "pipeline_run": {"type": "keyword"},
                        "extraction_method": {"type": "keyword"},
                        "year": {"type": "integer"},
                        "total_tests": {"type": "integer"},
                        "positive_cases": {"type": "integer"},
                        "negative_cases": {"type": "integer"},
                        "pos_rate": {"type": "float"},
                        "village": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
                        "original_village_name": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
                        "province_name": {"type": "keyword"},
                        "district_name": {"type": "keyword"},
                        "sector_name": {"type": "keyword"},
                        "cell_name": {"type": "keyword"},
                        "village_name": {"type": "keyword"},
                        "centroid_lat": {"type": "float"},
                        "centroid_lon": {"type": "float"},
                        "mean_slope": {"type": "float"},
                        "updated_at": {"type": "date"},
                        # CRITICAL: geo_shape must have explicit settings
                        "geometry_geojson": {
                            "type": "geo_shape",
                            "ignore_malformed": False  # Reject invalid geometries
                        }
                    }
                }
                
                # Create/recreate index with mapping
                try:
                    if es.indices.exists(index=index_name):
                        logging.info(f"Deleting existing index: {index_name}")
                        es.indices.delete(index=index_name)
                    
                    es.indices.create(
                        index=index_name,
                        body={
                            "mappings": mapping,
                            "settings": {
                                "number_of_shards": 1,
                                "number_of_replicas": 0,
                                "refresh_interval": "1s"
                            }
                        }
                    )
                    logging.info(f"Created index with mapping: {index_name}")
                except Exception as index_error:
                    logging.error(f"Index creation failed: {index_error}")
                    raise
                
                # Prepare bulk actions with detailed logging
                actions = []
                for i, record in enumerate(records):
                    # Pre-validate the record
                    validation_errors = []
                    
                    # Check for None in required numeric fields
                    numeric_fields = ['year', 'total_tests', 'positive_cases', 'negative_cases', 'pos_rate']
                    for field in numeric_fields:
                        if field in record and record[field] is None:
                            validation_errors.append(f"{field} is None")
                    
                    # Check geometry if present
                    if record.get('geometry_geojson') is not None:
                        geom = record['geometry_geojson']
                        if not isinstance(geom, dict):
                            validation_errors.append(f"geometry_geojson is {type(geom)}, not dict")
                        elif 'type' not in geom or 'coordinates' not in geom:
                            validation_errors.append("geometry_geojson missing type or coordinates")
                    
                    if validation_errors:
                        logging.warning(f"Record {i} validation issues: {validation_errors}")
                        logging.warning(f"Problematic record: {record}")
                    
                    action = {
                        "_index": index_name,
                        "_id": f"{table_name}_{i}",
                        "_source": record
                    }
                    actions.append(action)
                
                # Bulk load with DETAILED error capture
                max_retries = 3
                success_count = 0
                failed_items = []
                
                for retry in range(max_retries):
                    try:
                        # Use bulk with error details
                        from elasticsearch.helpers import bulk, BulkIndexError
                        
                        success_count, errors = bulk(
                            es, 
                            actions, 
                            request_timeout=120,
                            raise_on_error=False,  # Don't raise, capture errors
                            raise_on_exception=False,
                            chunk_size=50  # Smaller chunks for better error isolation
                        )
                        
                        # Log success
                        logging.info(f"Successfully indexed {success_count} documents")
                        
                        # Capture and log ALL errors in detail
                        if errors:
                            logging.error(f"ERRORS OCCURRED: {len(errors)} failed documents")
                            
                            for idx, error_info in enumerate(errors[:10]):  # Show first 10 errors
                                logging.error("=" * 60)
                                logging.error(f"ERROR {idx + 1}:")
                                
                                # Extract error details
                                if isinstance(error_info, dict):
                                    if 'index' in error_info:
                                        error_detail = error_info['index']
                                        logging.error(f"Document ID: {error_detail.get('_id', 'unknown')}")
                                        logging.error(f"Status: {error_detail.get('status', 'unknown')}")
                                        
                                        if 'error' in error_detail:
                                            error_obj = error_detail['error']
                                            logging.error(f"Error Type: {error_obj.get('type', 'unknown')}")
                                            logging.error(f"Reason: {error_obj.get('reason', 'unknown')}")
                                            
                                            # Log the actual document that failed
                                            doc_id = error_detail.get('_id', '')
                                            if doc_id:
                                                doc_idx = int(doc_id.split('_')[-1]) if '_' in doc_id else 0
                                                if doc_idx < len(records):
                                                    failed_doc = records[doc_idx]
                                                    logging.error(f"Failed document preview: {str(failed_doc)[:500]}")
                                else:
                                    logging.error(f"Error info: {error_info}")
                                logging.error("=" * 60)
                            
                            failed_items = errors
                        
                        loading_results[table_name] = {
                            'index': index_name,
                            'success_count': success_count,
                            'failed_count': len(failed_items),
                            'source_type': records[0].get('source_type', 'unknown') if records else 'unknown',
                            'retry_count': retry,
                            'error_details': [str(e)[:200] for e in failed_items[:5]] if failed_items else []
                        }
                        total_loaded += success_count
                        
                        break  # Success, exit retry loop
                        
                    except BulkIndexError as bulk_error:
                        logging.error(f"BulkIndexError on attempt {retry + 1}")
                        logging.error(f"Errors: {bulk_error.errors[:5]}")  # First 5 errors
                        
                        if retry < max_retries - 1:
                            import time
                            time.sleep(2 ** retry)
                        else:
                            loading_results[table_name] = {
                                'index': index_name,
                                'success_count': 0,
                                'failed_count': len(records),
                                'error': str(bulk_error)[:500]
                            }
                            
                    except Exception as bulk_retry_error:
                        logging.error(f"Bulk load attempt {retry + 1} failed: {bulk_retry_error}")
                        
                        if retry < max_retries - 1:
                            import time
                            time.sleep(2 ** retry)
                        else:
                            loading_results[table_name] = {
                                'index': index_name,
                                'success_count': 0,
                                'failed_count': len(records),
                                'error': str(bulk_retry_error)[:500]
                            }
            
            # Rest of function remains same...
            result = {
                'status': 'completed',
                'total_records_loaded': total_loaded,
                'loading_results': loading_results,
                'elasticsearch_host': ELASTICSEARCH_HOST,
                'elasticsearch_port': ELASTICSEARCH_PORT,
                'indices_created': len([r for r in loading_results.values() if r.get('success_count', 0) > 0]),
                'configuration_source': 'environment_variables',
                'automation_run': True
            }
            
            logging.info(f"Data loading completed. Total records loaded: {total_loaded}")
            return result
            
        except Exception as e:
            logging.error(f"Data loading failed: {e}")
            import traceback
            logging.error(traceback.format_exc())
            
            return {
                'status': 'failed',
                'error': str(e),
                'total_records_loaded': 0
            }

    @task(
        task_id="verify_data_loading",
        doc_md="Verify data loading success and quality"
    )
    def verify_data(load_result: Dict[str, Any]) -> Dict[str, Any]:
        """Verify data loading and perform quality checks."""
        logging.info("Starting authenticated data verification...")
        
        try:
            loading_results = load_result.get('loading_results', {})
            
            if not ELASTICSEARCH_AVAILABLE:
                return {
                    'overall_success': False,
                    'total_verified': 0,
                    'error': 'Elasticsearch not available'
                }
            
            es = get_elasticsearch_client()
            
            verification_results = {}
            total_verified = 0
            
            for table_name, load_info in loading_results.items():
                index_name = load_info.get('index')
                expected_count = load_info.get('success_count', 0)
                source_type = load_info.get('source_type', 'unknown')
                
                if not index_name:
                    continue
                
                try:
                    actual_count = es.count(index=index_name)['count']
                    
                    verification_results[table_name] = {
                        'index': index_name,
                        'expected_count': expected_count,
                        'actual_count': actual_count,
                        'verification_passed': actual_count == expected_count,
                        'source_type': source_type
                    }
                    
                    total_verified += actual_count
                    status = "PASS" if actual_count == expected_count else "FAIL"
                    logging.info(f"{status} {source_type.upper()} {table_name}: {actual_count}/{expected_count} documents verified")
                    
                except Exception as verify_error:
                    logging.error(f"Verification failed for {table_name}: {verify_error}")
                    verification_results[table_name] = {
                        'index': index_name,
                        'expected_count': expected_count,
                        'actual_count': 0,
                        'verification_passed': False,
                        'error': str(verify_error)
                    }
            
            overall_success = all(
                result.get('verification_passed', False) 
                for result in verification_results.values()
            )
            
            result = {
                'overall_success': overall_success,
                'total_verified': total_verified,
                'verification_results': verification_results,
                'configuration_source': load_result.get('configuration_source', 'unknown'),
                'automation_run': True
            }
            
            logging.info(f"Authenticated data verification completed. Overall success: {overall_success}")
            return result
            
        except Exception as e:
            logging.error(f"Data verification failed: {e}")
            raise

#     @task(
#     task_id="verify_all_malaria_data",
#     doc_md="Comprehensive verification using table configuration"
# )
#     def verify_all_data() -> Dict[str, Any]:
#         """Comprehensive verification using table configuration."""
#         logging.info("=" * 70)
#         logging.info("AUTOMATED COMPREHENSIVE VERIFICATION")
#         logging.info("=" * 70)

#         try:
#             if not ELASTICSEARCH_AVAILABLE:
#                 return {
#                     'connection_successful': False,
#                     'error': 'Elasticsearch not available'
#                 }

#             es = get_elasticsearch_client()
#             hook = get_postgres_hook()

#             # Get expected tables
#             if TABLE_CONFIG_AVAILABLE:
#                 from table_config import get_expected_tables
#                 expected_tables = get_expected_tables(hook)
#             else:
#                 expected_tables = EXPECTED_TABLES

#             logging.info(f"Expected tables/views: {len(expected_tables)}")

#             all_indices = es.indices.get_alias(index="*")
#             malaria_indices = {k: v for k, v in all_indices.items() if 'malaria' in k.lower()}

#             logging.info(f"Total indices: {len(all_indices)}")
#             logging.info(f"Malaria indices: {len(malaria_indices)}")

#             verification_results = {}
#             total_documents = 0
#             tables_found = 0
#             views_found = 0

#             for table_name, table_description in expected_tables.items():
#                 logging.info(f"Checking {table_description}: {table_name}")

#                 matching_indices = [
#                     idx for idx in malaria_indices.keys()
#                     if table_name.replace('_', '') in idx.replace('_', '').replace('-', '')
#                 ]

#                 if matching_indices:
#                     table_docs = 0

#                     # Determine source type
#                     if TABLE_CONFIG_AVAILABLE:
#                         from table_config import get_all_tables, get_all_views
#                         all_tables_dict = get_all_tables(hook)
#                         all_views_dict = get_all_views(hook)

#                         if table_name in all_views_dict:
#                             source_type = 'view'
#                             views_found += 1
#                         elif table_name in all_tables_dict:
#                             source_type = 'table'
#                             tables_found += 1
#                         else:
#                             source_type = 'unknown'
#                     else:
#                         source_type = 'view' if table_name in [
#                             config['view_name'] for config in VIEW_CONFIGURATIONS.values()
#                         ] else 'table'
#                         if source_type == 'table':
#                             tables_found += 1
#                         else:
#                             views_found += 1

#                     # Count documents in indices
#                     for index in matching_indices:
#                         try:
#                             count = es.count(index=index)['count']
#                             table_docs += count
#                             logging.info(f"  {index}: {count:,} documents ({source_type})")
#                         except Exception as e:
#                             logging.error(f"  Error checking {index}: {e}")

#                     total_documents += table_docs
#                     verification_results[table_name] = {
#                         'found': True,
#                         'indices': matching_indices,
#                         'document_count': table_docs,
#                         'source_type': source_type
#                     }
#                 else:
#                     logging.info(f"  NOT FOUND")
#                     verification_results[table_name] = {
#                         'found': False,
#                         'indices': [],
#                         'document_count': 0,
#                         'source_type': 'unknown'
#                     }

#             # Success rate calculation
#             expected_count = len(expected_tables)
#             success_rate = ((tables_found + views_found) / expected_count) * 100 if expected_count > 0 else 0.0

#             # Check target view
#             target_view = 'hc_data_pos_per_village_with_geo_bugesera_kamabuye'
#             target_found = verification_results.get(target_view, {}).get('found', False)

#             logging.info("=" * 70)
#             logging.info("AUTOMATED COMPREHENSIVE VERIFICATION SUMMARY")
#             logging.info("=" * 70)
#             logging.info(f"Configuration source: {'table_config.py' if TABLE_CONFIG_AVAILABLE else 'legacy'}")
#             logging.info(f"Objects expected: {expected_count}")
#             logging.info(f"Tables found: {tables_found}")
#             logging.info(f"Views found: {views_found}")
#             logging.info(f"Total objects found: {tables_found + views_found}")
#             logging.info(f"Total documents: {total_documents:,}")
#             logging.info(f"Success rate: {success_rate:.1f}%")
#             logging.info(f"Target view found: {target_found}")
#             logging.info(f"Elasticsearch: {ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}")

#             if target_found:
#                 target_docs = verification_results[target_view]['document_count']
#                 logging.info(f"*** TARGET VIEW SUCCESS: {target_view} with {target_docs} documents ***")
#             else:
#                 logging.error(f"*** TARGET VIEW MISSING: {target_view} ***")

#             if tables_found + views_found > 0:
#                 logging.info("")
#                 logging.info("KIBANA SETUP INSTRUCTIONS:")
#                 logging.info("1. Open Kibana → Management → Stack Management")
#                 logging.info("2. Go to Index Patterns → Create index pattern")
#                 logging.info("3. Pattern: malaria_*")
#                 logging.info("4. Time field: @timestamp")
#                 logging.info("5. Go to Discover to explore your data")
#                 if target_found:
#                     logging.info(f"6. Look for your view data in: malaria_{target_view}_*")
#                 logging.info("7. Data refreshes automatically when pipeline runs")
#                 logging.info("")

#             return {
#                 'connection_successful': True,
#                 'configuration_source': 'table_config.py' if TABLE_CONFIG_AVAILABLE else 'legacy',
#                 'objects_expected': expected_count,
#                 'tables_found': tables_found,
#                 'views_found': views_found,
#                 'total_objects_found': tables_found + views_found,
#                 'total_documents': total_documents,
#                 'success_rate': success_rate,
#                 'target_view_found': target_found,
#                 'verification_results': verification_results,
#                 'elasticsearch_config': {
#                     'host': ELASTICSEARCH_HOST,
#                     'port': ELASTICSEARCH_PORT,
#                     'user': ELASTICSEARCH_USER
#                 }
#             }

#         except Exception as e:
#             logging.error(f"Comprehensive verification failed: {e}")
#             return {
#                 'connection_successful': False,
#                 'error': str(e)
#             }


    @task(
        task_id="verify_all_malaria_data",
        doc_md="Comprehensive verification using table configuration"
    )
    def verify_all_data() -> Dict[str, Any]:
        """Comprehensive verification using table configuration."""
        logging.info("=" * 70)
        logging.info("AUTOMATED COMPREHENSIVE VERIFICATION")
        logging.info("=" * 70)

        try:
            if not ELASTICSEARCH_AVAILABLE:
                return {
                    'connection_successful': False,
                    'error': 'Elasticsearch not available'
                }

            es = get_elasticsearch_client()
            hook = get_postgres_hook()  # Get hook for dynamic discovery

            # Get expected tables dynamically
            if TABLE_CONFIG_AVAILABLE:
                from table_config import get_expected_tables
                expected_tables = get_expected_tables(hook)
            else:
                expected_tables = EXPECTED_TABLES

            logging.info(f"Expected tables/views: {len(expected_tables)}")
            
            # Safety check
            if len(expected_tables) == 0:
                logging.error("NO EXPECTED TABLES FOUND - Check table_config.py")
                logging.error("Falling back to hardcoded EXPECTED_TABLES")
                expected_tables = EXPECTED_TABLES if EXPECTED_TABLES else {}

            all_indices = es.indices.get_alias(index="*")
            malaria_indices = {k: v for k, v in all_indices.items() if 'malaria' in k.lower()}

            logging.info(f"Total indices: {len(all_indices)}")
            logging.info(f"Malaria indices: {len(malaria_indices)}")

            verification_results = {}
            total_documents = 0
            tables_found = 0
            views_found = 0

            for table_name, table_description in expected_tables.items():
                logging.info(f"Checking {table_description}: {table_name}")

                matching_indices = [
                    idx for idx in malaria_indices.keys()
                    if table_name.replace('_', '') in idx.replace('_', '').replace('-', '')
                ]

                if matching_indices:
                    table_docs = 0

                    # Determine source type
                    if TABLE_CONFIG_AVAILABLE:
                        from table_config import get_all_tables, get_all_views
                        all_tables_dict = get_all_tables(hook)
                        all_views_dict = get_all_views(hook)

                        if table_name in all_views_dict:
                            source_type = 'view'
                            views_found += 1
                        elif table_name in all_tables_dict:
                            source_type = 'table'
                            tables_found += 1
                        else:
                            source_type = 'unknown'
                    else:
                        source_type = 'view' if table_name in [
                            config['view_name'] for config in VIEW_CONFIGURATIONS.values()
                        ] else 'table'
                        if source_type == 'table':
                            tables_found += 1
                        else:
                            views_found += 1

                    # Count documents
                    for index in matching_indices:
                        try:
                            count = es.count(index=index)['count']
                            table_docs += count
                            logging.info(f"  {index}: {count:,} documents ({source_type})")
                        except Exception as e:
                            logging.error(f"  Error checking {index}: {e}")

                    total_documents += table_docs
                    verification_results[table_name] = {
                        'found': True,
                        'indices': matching_indices,
                        'document_count': table_docs,
                        'source_type': source_type
                    }
                else:
                    logging.info(f"  NOT FOUND")
                    verification_results[table_name] = {
                        'found': False,
                        'indices': [],
                        'document_count': 0,
                        'source_type': 'unknown'
                    }

            # SAFE DIVISION - this was your bug
            expected_count = len(expected_tables)
            if expected_count > 0:
                success_rate = ((tables_found + views_found) / expected_count) * 100
            else:
                success_rate = 0.0
                logging.warning("No expected tables found - check table discovery")

            # Check target view
            target_view = 'hc_data_pos_per_village_with_geo_bugesera_kamabuye'
            target_found = verification_results.get(target_view, {}).get('found', False)

            logging.info("=" * 70)
            logging.info("AUTOMATED COMPREHENSIVE VERIFICATION SUMMARY")
            logging.info("=" * 70)
            logging.info(f"Configuration source: {'table_config.py' if TABLE_CONFIG_AVAILABLE else 'legacy'}")
            logging.info(f"Objects expected: {expected_count}")
            logging.info(f"Tables found: {tables_found}")
            logging.info(f"Views found: {views_found}")
            logging.info(f"Total objects found: {tables_found + views_found}")
            logging.info(f"Total documents: {total_documents:,}")
            logging.info(f"Success rate: {success_rate:.1f}%")
            logging.info(f"Target view found: {target_found}")
            logging.info(f"Elasticsearch: {ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}")

            if target_found:
                target_docs = verification_results[target_view]['document_count']
                logging.info(f"*** TARGET VIEW SUCCESS: {target_view} with {target_docs} documents ***")
            else:
                logging.error(f"*** TARGET VIEW MISSING: {target_view} ***")

            if tables_found + views_found > 0:
                logging.info("")
                logging.info("KIBANA SETUP INSTRUCTIONS:")
                logging.info("1. Open Kibana → Management → Stack Management")
                logging.info("2. Go to Index Patterns → Create index pattern")
                logging.info("3. Pattern: malaria_*")
                logging.info("4. Time field: @timestamp")
                logging.info("5. Go to Discover to explore your data")
                if target_found:
                    logging.info(f"6. Look for your view data in: malaria_{target_view}")
                logging.info("7. Data refreshes automatically when pipeline runs")

            return {
                'connection_successful': True,
                'configuration_source': 'table_config.py' if TABLE_CONFIG_AVAILABLE else 'legacy',
                'objects_expected': expected_count,
                'tables_found': tables_found,
                'views_found': views_found,
                'total_objects_found': tables_found + views_found,
                'total_documents': total_documents,
                'success_rate': success_rate,
                'target_view_found': target_found,
                'verification_results': verification_results,
                'elasticsearch_config': {
                    'host': ELASTICSEARCH_HOST,
                    'port': ELASTICSEARCH_PORT,
                    'user': ELASTICSEARCH_USER
                }
            }

        except Exception as e:
            logging.error(f"Comprehensive verification failed: {e}")
            import traceback
            logging.error(traceback.format_exc())
            return {
                'connection_successful': False,
                'error': str(e)
            }

    @task(
        task_id="send_completion_notification",
        doc_md="Send completion notification for pipeline runs"
    )
    def send_completion_notification(
        verification_result: Dict[str, Any], 
        comprehensive_verification: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Send completion notification for pipeline runs."""
        logging.info("=" * 60)
        logging.info("PIPELINE COMPLETION NOTIFICATION")
        logging.info("=" * 60)
        
        try:
            overall_success = verification_result.get('overall_success', False)
            total_verified = verification_result.get('total_verified', 0)
            target_view_found = comprehensive_verification.get('target_view_found', False)
            success_rate = comprehensive_verification.get('success_rate', 0)
            
            notification = {
                'pipeline_status': 'SUCCESS' if overall_success else 'PARTIAL SUCCESS',
                'automation_run': True,
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'total_records_processed': total_verified,
                'target_view_available': target_view_found,
                'success_rate': f"{success_rate:.1f}%",
                'kibana_ready': target_view_found and total_verified > 0,
                'elasticsearch_config': comprehensive_verification.get('elasticsearch_config', {})
            }
            
            logging.info(f"Pipeline Status: {notification['pipeline_status']}")
            logging.info(f"Records Processed: {total_verified:,}")
            logging.info(f"Target View Available: {target_view_found}")
            logging.info(f"Success Rate: {success_rate:.1f}%")
            logging.info(f"Elasticsearch: {ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}")
            
            if notification['kibana_ready']:
                logging.info("*** KIBANA READY: Your malaria data is available for analysis ***")
                logging.info("*** Go to Kibana → Discover → Pattern: malaria_* ***")
            
            logging.info("=" * 60)
            
            return notification
            
        except Exception as e:
            logging.error(f"Notification failed: {e}")
            return {
                'pipeline_status': 'ERROR',
                'error': str(e),
                'automation_run': True
            }



    @task(
        task_id="diagnose_failed_tables",
        doc_md="Identify which tables failed to load and why"
    )
    def diagnose_failed_tables(load_result: Dict[str, Any]) -> Dict[str, Any]:
        """Diagnose which tables failed and provide detailed reasons."""
        logging.info("=" * 60)
        logging.info("DIAGNOSING FAILED TABLES")
        logging.info("=" * 60)
        
        loading_results = load_result.get('loading_results', {})
        
        successful_tables = []
        failed_tables = []
        
        # Check what was actually loaded
        for table_name, result in loading_results.items():
            success_count = result.get('success_count', 0)
            failed_count = result.get('failed_count', 0)
            error = result.get('error')
            
            if success_count > 0:
                successful_tables.append({
                    'table': table_name,
                    'records': success_count,
                    'source_type': result.get('source_type', 'unknown')
                    })
            elif error:
                failed_tables.append({
                    'table': table_name,
                    'error': error,
                    'failed_count': failed_count
                })
        
        # Check expected tables - use the static EXPECTED_TABLES from module level
        # This is safe because it's populated at parse time with fallback values
        expected_but_missing = []
        for expected_table in EXPECTED_TABLES.keys():
            if expected_table not in loading_results:
                expected_but_missing.append(expected_table)
        
        logging.info(f"\n✓ SUCCESSFUL TABLES ({len(successful_tables)}):")
        for item in successful_tables:
            logging.info(f"  - {item['table']}: {item['records']} records ({item['source_type']})")
        
        logging.info(f"\n✗ FAILED TABLES ({len(failed_tables)}):")
        for item in failed_tables:
            logging.info(f"  - {item['table']}")
            logging.info(f"    Error: {item['error'][:200]}")
            logging.info(f"    Failed records: {item['failed_count']}")
        
        logging.info(f"\n⚠ EXPECTED BUT MISSING ({len(expected_but_missing)}):")
        for table in expected_but_missing:
            logging.info(f"  - {table}: Not extracted or transformed")
        
        logging.info("=" * 60)
        
        return {
            'successful_count': len(successful_tables),
            'failed_count': len(failed_tables),
            'missing_count': len(expected_but_missing),
            'successful_tables': successful_tables,
            'failed_tables': failed_tables,
            'missing_tables': expected_but_missing
        }
    @task(
        task_id="save_pipeline_run_time",
        doc_md="Save current run time for next check"
    )
    def save_run_time():
        """Save current timestamp for next pipeline run."""
        current_time = datetime.now(timezone.utc).isoformat()
        Variable.set("last_pipeline_run", current_time)
        logging.info(f"Saved pipeline run time: {current_time}")
        return current_time
    
    # =============================================================================
    # TASK FLOW DEFINITION
    # =============================================================================

    # Task instances
    data_check = check_for_new_data()
    create_views = create_or_update_views()
    raw_data = extract_data()
    transformed_data = transform_data(raw_data)
    load_result = load_data(transformed_data)
    verification_result = verify_data(load_result)
    comprehensive_verification = verify_all_data()
    completion_notification = send_completion_notification(verification_result, comprehensive_verification)
    save_time = save_run_time()  # NEW

    # Task flow
    data_check >> create_views >> raw_data >> transformed_data >> load_result >> [
        verification_result, 
        comprehensive_verification,
        diagnose_failed_tables(load_result)  # ADD THIS
    ] >> completion_notification >> save_time  # ADDED save_time

# Create the DAG instance
dag_instance = malaria_pipeline_complete_fixed()
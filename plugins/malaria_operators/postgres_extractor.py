

"""
PostgreSQL Data Extractor - Extracts malaria data from PostgreSQL
"""

import logging
import os
import sys
import psycopg2
from psycopg2.extras import RealDictCursor

# Add path for local imports
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

# FIXED IMPORTS - match your actual file locations
from malaria_config.database_config import get_postgres_config

# Import table config from the correct location
try:
    # Try plugins-level import first
    from table_config import TARGET_TABLES, get_all_tables, get_all_views
except ImportError:
    # Fallback: try malaria_config import
    try:
        from malaria_config.table_config import TARGET_TABLES, get_all_tables, get_all_views
    except ImportError:
        # Last fallback: empty config
        TARGET_TABLES = {}
        logging.warning("Could not import table_config, using empty configuration")

logger = logging.getLogger(__name__)


def extract_malaria_data():
    """Extract malaria data from PostgreSQL"""
    logger.info("=== EXTRACTING MALARIA DATA FROM POSTGRESQL ===")
    
    errors = []
    extracted_data = {}
    conn = None
    
    try:
        pg_config = get_postgres_config()
        conn = _connect_to_postgres(pg_config)
        
        # Get all tables (both regular and views)
        all_tables = TARGET_TABLES.copy()
        
        # Add views if function exists
        try:
            all_views = get_all_views()
            all_tables.update(all_views)
        except (NameError, AttributeError):
            pass
        
        for table_name, table_config in all_tables.items():
            logger.info(f"Extracting: {table_name}")
            
            try:
                data = _extract_table_data(conn, table_name, table_config)
                
                extracted_data[table_config.get("alias", table_name)] = {
                    "table_name": table_name,
                    "alias": table_config.get("alias", table_name),
                    "description": table_config.get("description", ""),
                    "columns": table_config.get("columns", []),
                    "record_count": len(data),
                    "data": data,
                    "source_type": table_config.get("source_type", "table")
                }
                logger.info(f"✓ {table_name}: {len(data)} records extracted")
                
            except Exception as e:
                logger.error(f"❌ Failed to extract {table_name}: {e}")
                if conn:
                    conn.rollback()
                errors.append({"table": table_name, "error": str(e)})
                continue
        
        if not extracted_data:
            raise ValueError("No data was successfully extracted from any table")
        
        # Log summary
        total_records = sum(t["record_count"] for t in extracted_data.values())
        logger.info(f"✅ Extraction complete: {len(extracted_data)} tables, {total_records} total records")
        
        return extracted_data
        
    except Exception as e:
        logger.error(f" Data extraction failed: {e}", exc_info=True)
        raise
    finally:
        if conn:
            conn.close()


def _connect_to_postgres(config):
    """Create PostgreSQL connection using psycopg2."""
    try:
        return psycopg2.connect(
            host=config["host"],
            database=config["database"],
            user=config["user"],
            password=config["password"],
            port=config["port"],
        )
    except Exception as e:
        logger.error(f"Failed to connect to PostgreSQL: {e}")
        raise


def _extract_table_data(conn, table_name, table_config):
    """
    Extract data from a specific table.
    By default, limits to 10,000 rows for safety.
    """
    columns = table_config.get("columns", [])
    
    # If no columns specified, get all columns
    if not columns:
        query = f'SELECT * FROM "{table_name}" LIMIT 10000'
    else:
        columns_str = ", ".join(f'"{col}"' for col in columns)
        query = f'SELECT {columns_str} FROM "{table_name}" LIMIT 10000'
    
    cursor = conn.cursor(cursor_factory=RealDictCursor)
    cursor.execute(query)
    
    # Convert rows into plain dicts
    data = [dict(row) for row in cursor.fetchall()]
    
    cursor.close()
    return data
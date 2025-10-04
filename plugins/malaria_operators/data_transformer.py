"""
Data Transformer - Clean and Modular
Handles data transformation for Elasticsearch with GeoJSON support
"""

import logging
import os
import sys
from datetime import datetime

# Add path for local imports
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

# Import processing modules
from malaria_utils.geojson_processor import process_record_fields
from malaria_utils.field_mappings import get_field_mapping

logger = logging.getLogger(__name__)

def transform_for_elasticsearch(extracted_data):
    """
    Transform extracted data for Elasticsearch loading
    
    Args:
        extracted_data: Data extracted from PostgreSQL tables
        
    Returns:
        dict: Transformed data ready for Elasticsearch indexing
    """
    logger.info("=== TRANSFORMING DATA FOR ELASTICSEARCH ===")
    
    try:
        if not extracted_data:
            raise ValueError("No data received from extraction")
        
        transformed_data = {}
        
        for table_alias, table_info in extracted_data.items():
            logger.info(f"Transforming: {table_alias}")
            
            documents = _create_elasticsearch_documents(table_alias, table_info)
            
            transformed_data[table_alias] = {
                'index_name': f"malaria_{table_alias}",
                'documents': documents,
                'document_count': len(documents),
                'source_table': table_info['table_name'],
                'mapping': get_field_mapping()
            }
            
            logger.info(f"Created {len(documents)} documents for malaria_{table_alias}")
        
        return {
            'status': 'success',
            'transformed_tables': len(transformed_data),
            'total_documents': sum(t['document_count'] for t in transformed_data.values()),
            'data': transformed_data
        }
        
    except Exception as e:
        logger.error(f"Data transformation failed: {e}")
        raise

def transform_for_elasticsearch_context(**context):
    """
    Legacy function that uses Airflow context (for backwards compatibility)
    
    Args:
        **context: Airflow context with task_instance for XCom pulls
        
    Returns:
        dict: Transformed data ready for Elasticsearch indexing
    """
    logger.info("=== TRANSFORMING DATA FOR ELASTICSEARCH (CONTEXT MODE) ===")
    
    try:
        extracted_data = context['task_instance'].xcom_pull(
            task_ids='extract_data', 
            key='extracted_data'
        )
        
        # Use the main function
        result = transform_for_elasticsearch(extracted_data)
        
        # Push to XCom for legacy compatibility
        context['task_instance'].xcom_push(key='transformed_data', value=result['data'])
        
        return result
        
    except Exception as e:
        logger.error(f"Data transformation failed: {e}")
        raise

def _create_elasticsearch_documents(table_alias, table_info):
    """Create Elasticsearch documents from table data with enhanced processing"""
    documents = []
    data_records = table_info['data']
    table_name = table_info['table_name']
    
    for i, record in enumerate(data_records):
        doc = {
            '_index': f"malaria_{table_alias}",
            '_id': f"{table_alias}_{i}",
            '_source': {
                'table_alias': table_alias,
                'table_name': table_name,
                'record_id': i,
                '@timestamp': datetime.now().isoformat(),
                'extracted_at': datetime.now().isoformat(),
                **process_record_fields(record, table_alias) 
            }
        }
        documents.append(doc)
    
    return documents


def normalize_timestamp(value):
    """Normalize timestamps to ISO8601 for Elasticsearch."""
    from datetime import datetime, timezone
    
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, str):
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
            try:
                dt = datetime.strptime(value, fmt)
                return dt.replace(tzinfo=timezone.utc).isoformat()
            except ValueError:
                continue
        # Already looks like ISO8601 → leave as is
        return value
    return str(value)


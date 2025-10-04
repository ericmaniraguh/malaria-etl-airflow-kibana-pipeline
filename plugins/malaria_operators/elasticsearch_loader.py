
# Save as: ./plugins/malaria_operators/elasticsearch_loader.py
"""
Elasticsearch Loader - Loads transformed data to Elasticsearch
"""

import logging
import os
import sys
from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

# Add path for local imports
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from malaria_config.database_config import get_elasticsearch_config

logger = logging.getLogger(__name__)

def load_to_elasticsearch(transformed_data):
    """Load transformed data to Elasticsearch"""
    logger.info("=== LOADING DATA TO ELASTICSEARCH ===")
    
    try:
        es_config = get_elasticsearch_config()
        es = _connect_to_elasticsearch(es_config)
        
        if not transformed_data:
            raise ValueError("No transformed data received")
        
        loading_results = {}
        
        # Extract the actual data from the transformation result
        if isinstance(transformed_data, dict) and 'data' in transformed_data:
            data_to_load = transformed_data['data']
        else:
            data_to_load = transformed_data
        
        for table_alias, table_info in data_to_load.items():
            index_name = table_info['index_name']
            documents = table_info['documents']
            mapping = table_info.get('mapping', {})
            
            logger.info(f"Loading {len(documents)} documents to {index_name}")
            
            # Create index with mapping if it doesn't exist
            if not es.indices.exists(index=index_name):
                es.indices.create(
                    index=index_name,
                    body={
                        "mappings": mapping,
                        "settings": {
                            "number_of_shards": 1,
                            "number_of_replicas": 0
                        }
                    }
                )
            
            # Bulk load documents
            success_count, failed_items = bulk(
                es,
                documents,
                index=index_name,
                chunk_size=100,
                max_retries=3,
                initial_backoff=2,
                max_backoff=600
            )
            
            loading_results[index_name] = {
                'documents_loaded': success_count,
                'documents_failed': len(failed_items) if failed_items else 0,
                'table_source': table_info['source_table'],
                'status': 'success' if success_count > 0 else 'failed'
            }
            
            logger.info(f"✓ {index_name}: {success_count} documents loaded")
        
        total_loaded = sum(r['documents_loaded'] for r in loading_results.values())
        
        return {
            'status': 'success',
            'indices_created': len(loading_results),
            'total_documents_loaded': total_loaded,
            'loading_results': loading_results
        }
        
    except Exception as e:
        logger.error(f"Elasticsearch loading failed: {e}")
        raise

# Keep the old function for backwards compatibility
def load_to_elasticsearch_context(**context):
    """Legacy function that uses Airflow context"""
    transformed_data = context['task_instance'].xcom_pull(
        task_ids='transform_data',
        key='transformed_data'
    )
    return load_to_elasticsearch(transformed_data)


def _connect_to_elasticsearch(config):
    """Create Elasticsearch connection"""
    es = Elasticsearch(
        hosts=[{
            "host": config['host'],
            "port": config['port'],
            "scheme": "http"
        }],
        basic_auth=(config['user'], config['password']),
        verify_certs=False,
        ssl_show_warn=False,
        timeout=30,
        max_retries=3,
        retry_on_timeout=True
    )
    
    # Test connection
    if not es.ping():
        raise ConnectionError(f"Cannot connect to Elasticsearch at {config['host']}:{config['port']}")
    
    return es
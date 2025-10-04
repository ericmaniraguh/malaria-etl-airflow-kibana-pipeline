
# ======================================
# FILE: plugins/malaria_operators/data_verifier.py (FIXED)
# ======================================
"""
Data Verifier - FIXED IMPORTS
"""

import logging
import os
import sys
from elasticsearch import Elasticsearch

# Add path for local imports
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from malaria_config.database_config import get_elasticsearch_config

logger = logging.getLogger(__name__)

def verify_data_loading(loading_results=None):
    """Verify data was successfully loaded and is searchable"""
    logger.info("=== VERIFYING DATA IN ELASTICSEARCH ===")
    
    try:
        es_config = get_elasticsearch_config()
        es = _connect_to_elasticsearch(es_config)
        
        # If no loading results provided, get them directly from Elasticsearch
        if not loading_results:
            logger.info("No loading results provided, checking Elasticsearch directly")
            return _verify_elasticsearch_directly(es)
        
        verification_results = {}
        
        for index_name, load_info in loading_results.items():
            try:
                result = _verify_index(es, index_name, load_info)
                verification_results[index_name] = result
                
                if result['status'] == 'success':
                    logger.info(f"✓ {index_name}: {result['document_count']} docs verified")
                else:
                    logger.error(f"❌ {index_name}: {result.get('error', 'Unknown error')}")
                    
            except Exception as e:
                logger.error(f"Verification failed for {index_name}: {e}")
                verification_results[index_name] = {
                    'status': 'error',
                    'error': str(e)
                }
        
        successful_indices = [
            idx for idx, result in verification_results.items()
            if result.get('status') == 'success'
        ]
        
        total_docs = sum(
            result.get('document_count', 0)
            for result in verification_results.values()
            if result.get('status') == 'success'
        )
        
        _log_kibana_instructions(successful_indices, total_docs)
        
        return {
            'status': 'success',
            'verified_indices': len(successful_indices),
            'total_documents': total_docs,
            'verification_results': verification_results
        }
        
    except Exception as e:
        logger.error(f"Data verification failed: {e}")
        raise

def _verify_elasticsearch_directly(es):
    """Verify by checking Elasticsearch directly when no loading results available"""
    try:
        # Get all malaria indices
        all_indices = es.indices.get_alias(index="*malaria*")
        
        verification_results = {}
        total_documents = 0
        
        for index_name in all_indices.keys():
            try:
                stats = es.indices.stats(index=index_name)
                doc_count = stats['indices'][index_name]['total']['docs']['count']
                total_documents += doc_count
                
                verification_results[index_name] = {
                    'status': 'success',
                    'document_count': doc_count,
                    'verification_method': 'direct_elasticsearch'
                }
                
                logger.info(f"✓ {index_name}: {doc_count} documents verified")
                
            except Exception as e:
                verification_results[index_name] = {
                    'status': 'error',
                    'error': str(e)
                }
        
        _log_kibana_instructions(list(all_indices.keys()), total_documents)
        
        return {
            'status': 'success',
            'verification_method': 'direct_elasticsearch',
            'verified_indices': len([r for r in verification_results.values() if r['status'] == 'success']),
            'total_documents': total_documents,
            'verification_results': verification_results
        }
        
    except Exception as e:
        logger.error(f"Direct Elasticsearch verification failed: {e}")
        raise

# Keep old function for backwards compatibility
def verify_data_loading_context(**context):
    """Legacy function that uses Airflow context"""
    loading_results = context['task_instance'].xcom_pull(
        task_ids='load_to_elasticsearch',  # Fixed task name
        key='loading_results'
    )
    return verify_data_loading(loading_results)

def _connect_to_elasticsearch(config):
    """Create Elasticsearch connection for verification"""
    es = Elasticsearch(
        hosts=[{
            "host": config['host'],
            "port": config['port'],
            "scheme": "http"
        }],
        basic_auth=(config['user'], config['password']),
        verify_certs=False,
        ssl_show_warn=False
    )
    return es

def _verify_index(es, index_name, load_info):
    """Verify a specific index"""
    if not es.indices.exists(index=index_name):
        return {
            'status': 'error',
            'error': 'Index does not exist'
        }
    
    stats = es.indices.stats(index=index_name)
    doc_count = stats['indices'][index_name]['total']['docs']['count']
    
    search_result = es.search(
        index=index_name,
        body={
            "query": {"match_all": {}},
            "size": 2
        }
    )
    
    searchable_docs = search_result['hits']['total']['value']
    sample_docs = search_result['hits']['hits']
    
    return {
        'status': 'success',
        'document_count': doc_count,
        'searchable_documents': searchable_docs,
        'sample_documents': [doc['_source'] for doc in sample_docs],
        'source_table': load_info.get('table_source', 'unknown')
    }

def _log_kibana_instructions(successful_indices, total_docs):
    """Log instructions for setting up Kibana"""
    if successful_indices:
        logger.info(" MALARIA DATA SUCCESSFULLY LOADED!")
        logger.info(f" Total documents: {total_docs}")
        logger.info(f" Available indices: {successful_indices}")
        logger.info("")
        logger.info(" KIBANA SETUP INSTRUCTIONS:")
        logger.info("1. Open Kibana → Stack Management → Index Patterns")
        logger.info("2. Create index pattern: malaria_*")
        logger.info("3. Select @timestamp as time field")
        logger.info("4. Go to Discover to explore your malaria data")
    else:
        logger.error(" No data successfully verified in Elasticsearch")
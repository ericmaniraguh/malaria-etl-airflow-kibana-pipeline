"""
Optimized test suite for data_verifier.py
Comprehensive coverage including error handling, edge cases, and integration scenarios
"""

import pytest
import sys
import os
from unittest.mock import patch, MagicMock, call
from elasticsearch.exceptions import ConnectionError, NotFoundError, RequestError

# Add the plugins directory to the path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "plugins"))

from malaria_operators.data_verifier import (
    verify_data_loading,
    verify_data_loading_context,
    _connect_to_elasticsearch,
    _verify_index,
    _verify_elasticsearch_directly,
    _log_kibana_instructions
)

# =============================================================================
# FIXTURES
# =============================================================================

@pytest.fixture
def mock_es_config():
    """Mock Elasticsearch configuration"""
    return {
        'host': 'localhost',
        'port': 9200,
        'user': 'elastic',
        'password': 'password'
    }

@pytest.fixture
def sample_loading_results():
    """Sample loading results for testing"""
    return {
        'malaria_hc_raw_2024_01': {
            'table_source': 'hc_raw_bugesera_kamabuye',
            'documents_loaded': 150,
            'status': 'success'
        },
        'malaria_monthly_data_2024_01': {
            'table_source': 'hc_data_monthly_positivity',
            'documents_loaded': 50,
            'status': 'success'
        }
    }

@pytest.fixture
def mock_elasticsearch():
    """Mock Elasticsearch client"""
    mock_es = MagicMock()
    mock_es.indices.exists.return_value = True
    mock_es.indices.stats.return_value = {
        'indices': {
            'test_index': {
                'total': {
                    'docs': {
                        'count': 100
                    }
                }
            }
        }
    }
    mock_es.search.return_value = {
        'hits': {
            'total': {'value': 100},
            'hits': [
                {'_source': {'id': 1, 'data': 'test1'}},
                {'_source': {'id': 2, 'data': 'test2'}}
            ]
        }
    }
    return mock_es

@pytest.fixture
def mock_empty_elasticsearch():
    """Mock Elasticsearch with no indices"""
    mock_es = MagicMock()
    mock_es.indices.get_alias.return_value = {}
    return mock_es

# =============================================================================
# MAIN FUNCTION TESTS
# =============================================================================

class TestVerifyDataLoading:
    """Test main verify_data_loading function"""

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier._connect_to_elasticsearch')
    def test_verify_data_loading_success(self, mock_connect, mock_config, 
                                       mock_es_config, sample_loading_results, mock_elasticsearch):
        """Test successful data verification with loading results"""
        mock_config.return_value = mock_es_config
        mock_connect.return_value = mock_elasticsearch
        
        # Mock _verify_index to return success
        with patch('malaria_operators.data_verifier._verify_index') as mock_verify:
            mock_verify.return_value = {
                'status': 'success',
                'document_count': 100
            }
            
            result = verify_data_loading(sample_loading_results)
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 2
            assert result['total_documents'] == 200  # 100 * 2 indices
            assert 'verification_results' in result
            
            # Verify _verify_index was called for each index
            assert mock_verify.call_count == 2

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier._connect_to_elasticsearch')
    def test_verify_data_loading_no_results_provided(self, mock_connect, mock_config,
                                                   mock_es_config, mock_elasticsearch):
        """Test verification when no loading results provided"""
        mock_config.return_value = mock_es_config
        mock_connect.return_value = mock_elasticsearch
        
        with patch('malaria_operators.data_verifier._verify_elasticsearch_directly') as mock_direct:
            mock_direct.return_value = {
                'status': 'success',
                'verified_indices': 1,
                'total_documents': 50
            }
            
            result = verify_data_loading(None)
            
            assert result['status'] == 'success'
            mock_direct.assert_called_once_with(mock_elasticsearch)

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier._connect_to_elasticsearch')
    def test_verify_data_loading_with_failures(self, mock_connect, mock_config,
                                             mock_es_config, sample_loading_results, mock_elasticsearch):
        """Test verification with some indices failing"""
        mock_config.return_value = mock_es_config
        mock_connect.return_value = mock_elasticsearch
        
        def mock_verify_side_effect(es, index_name, load_info):
            if 'raw' in index_name:
                return {'status': 'success', 'document_count': 100}
            else:
                raise Exception("Index verification failed")
        
        with patch('malaria_operators.data_verifier._verify_index', side_effect=mock_verify_side_effect):
            result = verify_data_loading(sample_loading_results)
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 1  # Only one succeeded
            assert result['total_documents'] == 100
            
            # Check that error was recorded
            verification_results = result['verification_results']
            assert any(r.get('status') == 'error' for r in verification_results.values())

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    def test_verify_data_loading_connection_failure(self, mock_config, mock_es_config):
        """Test verification when Elasticsearch connection fails"""
        mock_config.return_value = mock_es_config
        
        with patch('malaria_operators.data_verifier._connect_to_elasticsearch', 
                  side_effect=ConnectionError("Connection failed")):
            
            with pytest.raises(ConnectionError):
                verify_data_loading({'test_index': {}})

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    def test_verify_data_loading_config_failure(self, mock_config):
        """Test verification when config loading fails"""
        mock_config.side_effect = Exception("Config error")
        
        with pytest.raises(Exception, match="Config error"):
            verify_data_loading({'test_index': {}})

# =============================================================================
# ELASTICSEARCH DIRECT VERIFICATION TESTS
# =============================================================================

class TestVerifyElasticsearchDirectly:
    """Test _verify_elasticsearch_directly function"""

    def test_verify_elasticsearch_directly_success(self, mock_elasticsearch):
        """Test direct Elasticsearch verification success"""
        mock_elasticsearch.indices.get_alias.return_value = {
            'malaria_index_1': {},
            'malaria_index_2': {}
        }
        
        mock_elasticsearch.indices.stats.return_value = {
            'indices': {
                'malaria_index_1': {'total': {'docs': {'count': 50}}},
                'malaria_index_2': {'total': {'docs': {'count': 75}}}
            }
        }
        
        with patch('malaria_operators.data_verifier._log_kibana_instructions'):
            result = _verify_elasticsearch_directly(mock_elasticsearch)
            
            assert result['status'] == 'success'
            assert result['verification_method'] == 'direct_elasticsearch'
            assert result['verified_indices'] == 2
            assert result['total_documents'] == 125

    def test_verify_elasticsearch_directly_no_indices(self, mock_empty_elasticsearch):
        """Test direct verification when no malaria indices exist"""
        with patch('malaria_operators.data_verifier._log_kibana_instructions'):
            result = _verify_elasticsearch_directly(mock_empty_elasticsearch)
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 0
            assert result['total_documents'] == 0

    def test_verify_elasticsearch_directly_index_stats_failure(self, mock_elasticsearch):
        """Test direct verification when index stats fail"""
        mock_elasticsearch.indices.get_alias.return_value = {
            'malaria_good_index': {},
            'malaria_bad_index': {}
        }
        
        def stats_side_effect(index):
            if 'good' in index:
                return {'indices': {index: {'total': {'docs': {'count': 50}}}}}
            else:
                raise Exception("Stats failed")
        
        mock_elasticsearch.indices.stats.side_effect = stats_side_effect
        
        with patch('malaria_operators.data_verifier._log_kibana_instructions'):
            result = _verify_elasticsearch_directly(mock_elasticsearch)
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 1  # Only good index succeeded
            
            # Check error was recorded
            verification_results = result['verification_results']
            assert verification_results['malaria_good_index']['status'] == 'success'
            assert verification_results['malaria_bad_index']['status'] == 'error'

    def test_verify_elasticsearch_directly_complete_failure(self, mock_elasticsearch):
        """Test direct verification when get_alias fails"""
        mock_elasticsearch.indices.get_alias.side_effect = Exception("Alias query failed")
        
        with pytest.raises(Exception, match="Alias query failed"):
            _verify_elasticsearch_directly(mock_elasticsearch)

# =============================================================================
# INDEX VERIFICATION TESTS
# =============================================================================

class TestVerifyIndex:
    """Test _verify_index function"""

    def test_verify_index_success(self, mock_elasticsearch):
        """Test successful index verification"""
        load_info = {'table_source': 'test_table', 'documents_loaded': 100}
        
        result = _verify_index(mock_elasticsearch, 'test_index', load_info)
        
        assert result['status'] == 'success'
        assert result['document_count'] == 100
        assert result['searchable_documents'] == 100
        assert result['source_table'] == 'test_table'
        assert len(result['sample_documents']) == 2

    def test_verify_index_not_exists(self, mock_elasticsearch):
        """Test verification when index doesn't exist"""
        mock_elasticsearch.indices.exists.return_value = False
        
        result = _verify_index(mock_elasticsearch, 'nonexistent_index', {})
        
        assert result['status'] == 'error'
        assert result['error'] == 'Index does not exist'

    def test_verify_index_stats_failure(self, mock_elasticsearch):
        """Test verification when stats query fails"""
        mock_elasticsearch.indices.stats.side_effect = Exception("Stats failed")
        
        with pytest.raises(Exception, match="Stats failed"):
            _verify_index(mock_elasticsearch, 'test_index', {})

    def test_verify_index_search_failure(self, mock_elasticsearch):
        """Test verification when search query fails"""
        mock_elasticsearch.search.side_effect = Exception("Search failed")
        
        with pytest.raises(Exception, match="Search failed"):
            _verify_index(mock_elasticsearch, 'test_index', {})

    def test_verify_index_missing_source_table(self, mock_elasticsearch):
        """Test verification with missing source table info"""
        load_info = {}  # No table_source
        
        result = _verify_index(mock_elasticsearch, 'test_index', load_info)
        
        assert result['status'] == 'success'
        assert result['source_table'] == 'unknown'

# =============================================================================
# CONNECTION TESTS
# =============================================================================

class TestConnectToElasticsearch:
    """Test _connect_to_elasticsearch function"""

    @patch('malaria_operators.data_verifier.Elasticsearch')
    def test_connect_to_elasticsearch_success(self, mock_es_class, mock_es_config):
        """Test successful Elasticsearch connection"""
        mock_es_instance = MagicMock()
        mock_es_class.return_value = mock_es_instance
        
        result = _connect_to_elasticsearch(mock_es_config)
        
        assert result == mock_es_instance
        
        # Verify connection parameters
        mock_es_class.assert_called_once_with(
            hosts=[{
                "host": "localhost",
                "port": 9200,
                "scheme": "http"
            }],
            basic_auth=("elastic", "password"),
            verify_certs=False,
            ssl_show_warn=False
        )

    @patch('malaria_operators.data_verifier.Elasticsearch')
    def test_connect_to_elasticsearch_with_ssl(self, mock_es_class):
        """Test Elasticsearch connection with SSL config"""
        ssl_config = {
            'host': 'secure.elasticsearch.com',
            'port': 9243,
            'user': 'admin',
            'password': 'secure_pass',
            'use_ssl': True
        }
        
        _connect_to_elasticsearch(ssl_config)
        
        # Should still create connection (SSL handling would be in actual implementation)
        mock_es_class.assert_called_once()

# =============================================================================
# LEGACY CONTEXT FUNCTION TESTS
# =============================================================================

class TestVerifyDataLoadingContext:
    """Test verify_data_loading_context function"""

    @patch('malaria_operators.data_verifier.verify_data_loading')
    def test_verify_data_loading_context_success(self, mock_verify):
        """Test context-based verification success"""
        mock_context = {
            'task_instance': MagicMock()
        }
        mock_loading_results = {'test_index': {'status': 'success'}}
        mock_context['task_instance'].xcom_pull.return_value = mock_loading_results
        
        mock_verify.return_value = {'status': 'success'}
        
        result = verify_data_loading_context(**mock_context)
        
        # Verify XCom pull was called correctly
        mock_context['task_instance'].xcom_pull.assert_called_once_with(
            task_ids='load_to_elasticsearch',
            key='loading_results'
        )
        
        # Verify main function was called with pulled results
        mock_verify.assert_called_once_with(mock_loading_results)
        
        assert result['status'] == 'success'

    @patch('malaria_operators.data_verifier.verify_data_loading')
    def test_verify_data_loading_context_no_xcom_data(self, mock_verify):
        """Test context-based verification when no XCom data available"""
        mock_context = {
            'task_instance': MagicMock()
        }
        mock_context['task_instance'].xcom_pull.return_value = None
        
        mock_verify.return_value = {'status': 'success'}
        
        result = verify_data_loading_context(**mock_context)
        
        # Should call verify with None (which triggers direct Elasticsearch check)
        mock_verify.assert_called_once_with(None)

    def test_verify_data_loading_context_invalid_context(self):
        """Test context-based verification with invalid context"""
        invalid_context = {}  # Missing task_instance
        
        with pytest.raises(KeyError):
            verify_data_loading_context(**invalid_context)

# =============================================================================
# UTILITY FUNCTION TESTS
# =============================================================================

class TestLogKibanaInstructions:
    """Test _log_kibana_instructions function"""

    @patch('malaria_operators.data_verifier.logger')
    def test_log_kibana_instructions_with_data(self, mock_logger):
        """Test Kibana instructions logging with successful indices"""
        successful_indices = ['malaria_index_1', 'malaria_index_2']
        total_docs = 150
        
        _log_kibana_instructions(successful_indices, total_docs)
        
        # Verify logging calls
        assert mock_logger.info.call_count >= 4  # At least 4 info messages
        
        # Check specific log messages
        log_calls = [call.args[0] for call in mock_logger.info.call_args_list]
        
        assert any("SUCCESSFULLY LOADED" in msg for msg in log_calls)
        assert any(f"Total documents: {total_docs}" in msg for msg in log_calls)
        assert any("KIBANA SETUP INSTRUCTIONS" in msg for msg in log_calls)
        assert any("malaria_*" in msg for msg in log_calls)

    @patch('malaria_operators.data_verifier.logger')
    def test_log_kibana_instructions_no_data(self, mock_logger):
        """Test Kibana instructions logging with no successful indices"""
        successful_indices = []
        total_docs = 0
        
        _log_kibana_instructions(successful_indices, total_docs)
        
        # Should log error message
        mock_logger.error.assert_called_once()
        error_msg = mock_logger.error.call_args[0][0]
        assert "No data successfully verified" in error_msg

# =============================================================================
# INTEGRATION TESTS
# =============================================================================

class TestDataVerifierIntegration:
    """Integration tests for complete verification workflow"""

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier.Elasticsearch')
    def test_full_verification_workflow_success(self, mock_es_class, mock_config, 
                                              mock_es_config, sample_loading_results):
        """Test complete verification workflow from start to finish"""
        mock_config.return_value = mock_es_config
        
        # Setup mock Elasticsearch
        mock_es = MagicMock()
        mock_es_class.return_value = mock_es
        
        # Mock all required Elasticsearch methods
        mock_es.indices.exists.return_value = True
        mock_es.indices.stats.return_value = {
            'indices': {
                'malaria_hc_raw_2024_01': {'total': {'docs': {'count': 150}}},
                'malaria_monthly_data_2024_01': {'total': {'docs': {'count': 50}}}
            }
        }
        mock_es.search.return_value = {
            'hits': {
                'total': {'value': 100},
                'hits': [{'_source': {'id': 1, 'patient': 'P001'}}]
            }
        }
        
        with patch('malaria_operators.data_verifier._log_kibana_instructions'):
            result = verify_data_loading(sample_loading_results)
            
            # Verify complete success
            assert result['status'] == 'success'
            assert result['verified_indices'] == 2
            assert result['total_documents'] == 200  # 150 + 50
            
            # Verify all indices were processed
            verification_results = result['verification_results']
            assert len(verification_results) == 2
            assert all(r['status'] == 'success' for r in verification_results.values())

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier.Elasticsearch')
    def test_full_verification_workflow_mixed_results(self, mock_es_class, mock_config, 
                                                    mock_es_config, sample_loading_results):
        """Test verification workflow with mixed success/failure results"""
        mock_config.return_value = mock_es_config
        
        mock_es = MagicMock()
        mock_es_class.return_value = mock_es
        
        # First index succeeds, second fails
        def exists_side_effect(index):
            return 'raw' in index
        
        mock_es.indices.exists.side_effect = exists_side_effect
        mock_es.indices.stats.return_value = {
            'indices': {
                'malaria_hc_raw_2024_01': {'total': {'docs': {'count': 150}}}
            }
        }
        mock_es.search.return_value = {
            'hits': {
                'total': {'value': 150},
                'hits': [{'_source': {'id': 1}}]
            }
        }
        
        with patch('malaria_operators.data_verifier._log_kibana_instructions'):
            result = verify_data_loading(sample_loading_results)
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 1  # Only one succeeded
            assert result['total_documents'] == 150
            
            # Check mixed results
            verification_results = result['verification_results']
            success_count = sum(1 for r in verification_results.values() if r['status'] == 'success')
            error_count = sum(1 for r in verification_results.values() if r['status'] == 'error')
            
            assert success_count == 1
            assert error_count == 1

# =============================================================================
# EDGE CASES AND ERROR HANDLING
# =============================================================================

class TestEdgeCasesAndErrorHandling:
    """Test edge cases and comprehensive error handling"""

    def test_verify_data_loading_empty_loading_results(self):
        """Test verification with empty loading results"""
        with patch('malaria_operators.data_verifier.get_elasticsearch_config') as mock_config, \
             patch('malaria_operators.data_verifier._connect_to_elasticsearch') as mock_connect, \
             patch('malaria_operators.data_verifier._log_kibana_instructions'):
            
            mock_config.return_value = {'host': 'localhost', 'port': 9200}
            mock_es = MagicMock()
            mock_connect.return_value = mock_es
            
            result = verify_data_loading({})  # Empty dict
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 0
            assert result['total_documents'] == 0

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier._connect_to_elasticsearch')
    def test_verify_data_loading_malformed_loading_results(self, mock_connect, mock_config):
        """Test verification with malformed loading results"""
        mock_config.return_value = {'host': 'localhost', 'port': 9200}
        mock_es = MagicMock()
        mock_connect.return_value = mock_es
        
        # Malformed loading results
        malformed_results = {
            'incomplete_index': {
                # Missing required fields
            },
            'another_index': None  # Null value
        }
        
        with patch('malaria_operators.data_verifier._verify_index') as mock_verify, \
             patch('malaria_operators.data_verifier._log_kibana_instructions'):
            
            mock_verify.return_value = {'status': 'success', 'document_count': 10}
            
            result = verify_data_loading(malformed_results)
            
            # Should handle gracefully
            assert result['status'] == 'success'
            assert 'verification_results' in result

    def test_verify_index_elasticsearch_request_error(self, mock_elasticsearch):
        """Test _verify_index with Elasticsearch request errors"""
        mock_elasticsearch.indices.stats.side_effect = RequestError("Bad request")
        
        with pytest.raises(RequestError):
            _verify_index(mock_elasticsearch, 'test_index', {})

    def test_verify_index_elasticsearch_not_found_error(self, mock_elasticsearch):
        """Test _verify_index with NotFoundError"""
        mock_elasticsearch.search.side_effect = NotFoundError("Index not found")
        
        with pytest.raises(NotFoundError):
            _verify_index(mock_elasticsearch, 'test_index', {})

    @patch('malaria_operators.data_verifier.logger')
    def test_logging_with_unicode_data(self, mock_logger, mock_elasticsearch):
        """Test logging handles unicode data properly"""
        # Setup unicode data in search results
        mock_elasticsearch.search.return_value = {
            'hits': {
                'total': {'value': 1},
                'hits': [{'_source': {'name': 'José María', 'location': 'São Paulo'}}]
            }
        }
        
        result = _verify_index(mock_elasticsearch, 'test_index', {'table_source': 'unicode_table'})
        
        # Should handle unicode without errors
        assert result['status'] == 'success'
        assert 'José María' in str(result['sample_documents'])

# =============================================================================
# PERFORMANCE TESTS
# =============================================================================

class TestPerformance:
    """Test performance characteristics of data verification"""

    @patch('malaria_operators.data_verifier.get_elasticsearch_config')
    @patch('malaria_operators.data_verifier._connect_to_elasticsearch')
    def test_verification_performance_many_indices(self, mock_connect, mock_config, mock_elasticsearch):
        """Test verification performance with many indices"""
        mock_config.return_value = {'host': 'localhost', 'port': 9200}
        mock_connect.return_value = mock_elasticsearch
        
        # Create many loading results
        many_results = {
            f'malaria_index_{i}': {'table_source': f'table_{i}'}
            for i in range(50)  # 50 indices
        }
        
        with patch('malaria_operators.data_verifier._verify_index') as mock_verify, \
             patch('malaria_operators.data_verifier._log_kibana_instructions'):
            
            mock_verify.return_value = {'status': 'success', 'document_count': 100}
            
            import time
            start_time = time.time()
            
            result = verify_data_loading(many_results)
            
            end_time = time.time()
            execution_time = end_time - start_time
            
            # Should complete within reasonable time (adjust threshold as needed)
            assert execution_time < 5.0, f"Verification took too long: {execution_time}s"
            
            assert result['status'] == 'success'
            assert result['verified_indices'] == 50

    def test_memory_usage_large_sample_documents(self, mock_elasticsearch):
        """Test memory handling with large sample documents"""
        # Create large sample documents
        large_docs = []
        for i in range(100):  # Many documents
            large_docs.append({
                '_source': {
                    'id': i,
                    'large_field': 'x' * 1000,  # Large field
                    'metadata': {'created': f'2024-01-{i:02d}'}
                }
            })
        
        mock_elasticsearch.search.return_value = {
            'hits': {
                'total': {'value': 100},
                'hits': large_docs
            }
        }
        
        result = _verify_index(mock_elasticsearch, 'large_index', {})
        
        # Should handle large documents without memory issues
        assert result['status'] == 'success'
        assert len(result['sample_documents']) == 100
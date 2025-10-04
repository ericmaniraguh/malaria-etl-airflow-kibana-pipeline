
"""
Final optimized unit tests for malaria_data_pipeline_v3 DAG
Target: 90%+ coverage with comprehensive edge case testing
"""

import sys
import os
import pytest
from unittest.mock import patch, MagicMock, call, PropertyMock
from datetime import datetime, timedelta
from airflow.models import DagBag
from airflow.exceptions import AirflowSkipException

# Ensure /opt/airflow is on sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import dags.malaria_HC_data_pipeline as dag_module

# Skip entirely on Windows (Airflow not supported)
if sys.platform.startswith("win"):
    pytest.skip("DagBag tests are not supported on Windows. Use Linux/WSL2/Docker.", allow_module_level=True)

# =============================================================================
# OPTIMIZED FIXTURES
# =============================================================================

@pytest.fixture(scope="session")
def dag_bag():
    """Load the DAG bag once per test session"""
    project_root = os.path.dirname(os.path.dirname(__file__))
    dags_dir = os.path.join(project_root, "dags")
    return DagBag(dag_folder=dags_dir, include_examples=False)

@pytest.fixture(scope="session")
def dag(dag_bag):
    return dag_bag.get_dag("malaria_data_pipeline_v3")

@pytest.fixture
def mock_postgres_hook():
    """Reusable PostgreSQL hook mock"""
    with patch("dags.malaria_HC_data_pipeline.PostgresHook") as mock_hook:
        hook_instance = MagicMock()
        mock_hook.return_value = hook_instance
        yield hook_instance

@pytest.fixture
def sample_table_data():
    """Comprehensive sample data for testing"""
    return {
        'hc_raw_bugesera_kamabuye': {
            'columns': ['id', 'patient_id', 'test_date', 'result', 'created_at'],
            'data': [
                (1, 'P001', '2024-01-15', 'positive', '2024-01-15 10:00:00'),
                (2, 'P002', '2024-01-16', 'negative', '2024-01-16 11:00:00'),
                (3, 'P003', '2024-01-17', 'positive', '2024-01-17 12:00:00')
            ],
            'row_count': 3
        },
        'hc_data_monthly_positivity_bugesera_kamabuye': {
            'columns': ['month', 'positive_cases', 'total_tests', 'updated_at'],
            'data': [
                ('2024-01', 15, 100, '2024-01-31 23:59:59'),
                ('2024-02', 12, 95, '2024-02-29 23:59:59')
            ],
            'row_count': 2
        }
    }

# =============================================================================
# COMPREHENSIVE TASK FUNCTION TESTING
# =============================================================================

class TestTaskFunctions:
    """Comprehensive task function testing for maximum coverage"""

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    def test_check_for_new_data_testing_mode_enabled(self, mock_variable_get, dag):
        """Test testing mode override"""
        mock_variable_get.side_effect = lambda key, default: "true" if key == "enable_testing_mode" else default
        
        task = dag.get_task("check_for_new_data")
        result = task.python_callable()
        
        assert result is True

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    def test_check_for_new_data_with_new_records(self, mock_variable_get, dag, mock_postgres_hook):
        """Test scenario with new records found"""
        mock_variable_get.side_effect = lambda key, default: {
            "enable_testing_mode": "false",
            "postgres_conn_id": "my_postgres",
            "new_data_window_minutes": "10"
        }.get(key, default)
        
        # Setup: Find table with new data
        mock_postgres_hook.get_records.side_effect = [
            [("hc_raw_test_table",)],  # Found table
            [("created_at", "timestamp")],  # Has timestamp column
        ]
        mock_postgres_hook.get_first.side_effect = [
            (100,),  # Total count
            (5,),    # New records count > 0
        ]
        
        task = dag.get_task("check_for_new_data")
        result = task.python_callable()
        
        assert result is True

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    def test_check_for_new_data_no_new_records(self, mock_variable_get, dag, mock_postgres_hook):
        """Test scenario with no new records"""
        mock_variable_get.side_effect = lambda key, default: {
            "enable_testing_mode": "false",
            "postgres_conn_id": "my_postgres",
            "new_data_window_minutes": "10"
        }.get(key, default)
        
        # Setup: Find table but no new data
        mock_postgres_hook.get_records.side_effect = [
            [("hc_raw_test_table",)],  # Found table
            [("created_at", "timestamp")],  # Has timestamp column
        ]
        mock_postgres_hook.get_first.side_effect = [
            (100,),  # Total count
            (0,),    # NO new records
        ]
        
        task = dag.get_task("check_for_new_data")
        result = task.python_callable()
        
        # Should return False: no new data AND successful_checks > 0
        assert result is False

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    def test_check_for_new_data_no_timestamp_column(self, mock_variable_get, dag, mock_postgres_hook):
        """Test fallback logic when no timestamp column exists"""
        mock_variable_get.side_effect = lambda key, default: "false" if key == "enable_testing_mode" else default
        
        # Setup: Table found but no timestamp column
        mock_postgres_hook.get_records.side_effect = [
            [("hc_raw_test_table",)],  # Found table
            [],  # NO timestamp columns
        ]
        mock_postgres_hook.get_first.return_value = (50,)  # Has records
        
        task = dag.get_task("check_for_new_data")
        result = task.python_callable()
        
        # Fallback logic: has records = new_records = 1, should return True
        assert result is True

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    def test_check_for_new_data_database_error(self, mock_variable_get, dag):
        """Test fail-open behavior on database errors"""
        mock_variable_get.side_effect = lambda key, default: "false" if key == "enable_testing_mode" else default
        
        with patch("dags.malaria_HC_data_pipeline.PostgresHook", side_effect=Exception("DB Error")):
            task = dag.get_task("check_for_new_data")
            result = task.python_callable()
            
            # Should fail-open and return True
            assert result is True

    def test_extract_data_with_comprehensive_mock(self, dag, mock_postgres_hook, sample_table_data):
        """Test extract_data with multiple tables and realistic responses"""
        # Setup responses for multiple table patterns
        mock_postgres_hook.get_records.side_effect = [
            # Pattern 1: hc_raw_%
            [("hc_raw_bugesera_kamabuye",)],
            sample_table_data['hc_raw_bugesera_kamabuye']['data'],
            [(col,) for col in sample_table_data['hc_raw_bugesera_kamabuye']['columns']],
            
            # Pattern 2: hc_data_monthly_positivity_%
            [("hc_data_monthly_positivity_bugesera_kamabuye",)],
            sample_table_data['hc_data_monthly_positivity_bugesera_kamabuye']['data'],
            [(col,) for col in sample_table_data['hc_data_monthly_positivity_bugesera_kamabuye']['columns']],
            
            # Remaining patterns return empty
            [], [], [], [], [], [], []
        ]
        
        task = dag.get_task("extract_malaria_data")
        result = task.python_callable()
        
        assert isinstance(result, dict)
        assert len(result) == 2
        assert "hc_raw_bugesera_kamabuye" in result
        assert "hc_data_monthly_positivity_bugesera_kamabuye" in result
        assert result["hc_raw_bugesera_kamabuye"]["row_count"] == 3
        assert result["hc_data_monthly_positivity_bugesera_kamabuye"]["row_count"] == 2

    def test_extract_data_with_custom_operators(self, dag):
        """Test extract_data fallback when custom operators fail"""
        with patch.object(dag_module, 'CUSTOM_OPERATORS_AVAILABLE', True), \
             patch('dags.malaria_HC_data_pipeline.extract_malaria_data', side_effect=Exception("Custom failed")), \
             patch("dags.malaria_HC_data_pipeline.PostgresHook") as mock_hook_class:
            
            mock_hook = MagicMock()
            mock_hook_class.return_value = mock_hook
            mock_hook.get_records.side_effect = [
                [("test_table",)], [(1, "test")], [("id",), ("data",)],
                [], [], [], [], [], [], [], []
            ]
            
            task = dag.get_task("extract_malaria_data")
            result = task.python_callable()
            
            # Should fallback to built-in implementation
            assert isinstance(result, dict)

    def test_extract_data_table_access_failure(self, dag, mock_postgres_hook):
        """Test graceful handling of table access failures"""
        mock_postgres_hook.get_records.side_effect = [
            [("accessible_table",)],  # Table found
            Exception("Access denied"),  # Data extraction fails
            [], [], [], [], [], [], [], []  # Remaining patterns
        ]
        
        task = dag.get_task("extract_malaria_data")
        result = task.python_callable()
        
        # Should continue processing and return partial results
        assert isinstance(result, dict)

    def test_transform_data_comprehensive(self, dag, sample_table_data):
        """Test transform_data with realistic data structures"""
        task = dag.get_task("transform_for_elasticsearch")
        result = task.python_callable(sample_table_data)
        
        assert isinstance(result, dict)
        assert len(result) == 2
        
        # Verify transformation structure
        for table_name, records in result.items():
            assert isinstance(records, list)
            assert len(records) > 0
            
            for record in records:
                # Check required metadata fields
                assert '@timestamp' in record
                assert 'source_table' in record
                assert 'pipeline_run' in record
                assert record['source_table'] == table_name
                
                # Check null value handling
                for key, value in record.items():
                    if value is None:
                        assert record[key] == ''

    def test_transform_data_edge_cases(self, dag):
        """Test transform_data with edge cases"""
        task = dag.get_task("transform_for_elasticsearch")
        
        # Test empty input
        result = task.python_callable({})
        assert result == {}
        
        # Test None input
        result = task.python_callable(None)
        assert result == {}
        
        # Test malformed data
        malformed_data = {
            'bad_table': {
                'columns': ['a', 'b'],
                'data': [(1, 2, 3)],  # Mismatched columns/data
                'row_count': 1
            }
        }
        result = task.python_callable(malformed_data)
        assert isinstance(result, dict)

    def test_transform_data_with_custom_operators(self, dag, sample_table_data):
        """Test transform_data with custom operators enabled"""
        with patch.object(dag_module, 'CUSTOM_OPERATORS_AVAILABLE', True), \
             patch('dags.malaria_HC_data_pipeline.transform_for_elasticsearch') as mock_transform:
            
            mock_transform.return_value = {'transformed': 'data'}
            
            task = dag.get_task("transform_for_elasticsearch")
            result = task.python_callable(sample_table_data)
            
            assert result == {'transformed': 'data'}
            mock_transform.assert_called_once_with(sample_table_data)

    @patch("elasticsearch.Elasticsearch")
    @patch("elasticsearch.helpers.bulk")
    def test_load_data_successful(self, mock_bulk, mock_es_class, dag):
        """Test successful data loading to Elasticsearch"""
        # Setup mocks
        mock_es = MagicMock()
        mock_es.ping.return_value = True
        mock_es_class.return_value = mock_es
        mock_bulk.return_value = (3, [])  # 3 successful, no failures
        
        transformed_data = {
            'test_table': [
                {'id': 1, '@timestamp': '2024-01-01T00:00:00'},
                {'id': 2, '@timestamp': '2024-01-01T00:00:00'},
                {'id': 3, '@timestamp': '2024-01-01T00:00:00'}
            ]
        }
        
        task = dag.get_task("load_to_elasticsearch")
        result = task.python_callable(transformed_data)
        
        assert result['status'] == 'completed'
        assert result['total_records_loaded'] == 3
        assert 'loading_results' in result
        assert 'test_table' in result['loading_results']

    @patch("elasticsearch.Elasticsearch")
    @patch("elasticsearch.helpers.bulk")
    def test_load_data_with_failures(self, mock_bulk, mock_es_class, dag):
        """Test data loading with some bulk failures"""
        mock_es = MagicMock()
        mock_es.ping.return_value = True
        mock_es_class.return_value = mock_es
        mock_bulk.return_value = (2, ['failed_item'])  # 2 successful, 1 failure
        
        transformed_data = {
            'test_table': [
                {'id': 1}, {'id': 2}, {'id': 3}
            ]
        }
        
        task = dag.get_task("load_to_elasticsearch")
        result = task.python_callable(transformed_data)
        
        assert result['status'] == 'completed'
        assert result['total_records_loaded'] == 2
        assert result['loading_results']['test_table']['failed_count'] == 1

    @patch("elasticsearch.Elasticsearch")
    def test_load_data_connection_failure(self, mock_es_class, dag):
        """Test handling of Elasticsearch connection failures"""
        mock_es = MagicMock()
        mock_es.ping.return_value = False
        mock_es_class.return_value = mock_es
        
        task = dag.get_task("load_to_elasticsearch")
        
        with pytest.raises(Exception, match="Cannot connect to Elasticsearch"):
            task.python_callable({'test': [{'data': 'value'}]})

    def test_load_data_empty_input(self, dag):
        """Test load_data with empty input"""
        task = dag.get_task("load_to_elasticsearch")
        result = task.python_callable({})
        
        assert result['status'] == 'no_data'
        assert result['records_loaded'] == 0

    @patch("elasticsearch.Elasticsearch")
    def test_verify_data_loading_successful(self, mock_es_class, dag):
        """Test successful data verification"""
        mock_es = MagicMock()
        mock_es.ping.return_value = True
        mock_es.count.return_value = {'count': 5}
        mock_es_class.return_value = mock_es
        
        load_result = {
            'loading_results': {
                'test_table': {
                    'index': 'malaria_test_table_2024_01',
                    'success_count': 5,
                    'failed_count': 0
                }
            }
        }
        
        task = dag.get_task("verify_data_loading")
        result = task.python_callable(load_result)
        
        assert result['overall_success'] is True
        assert result['total_verified'] == 5

    @patch("elasticsearch.Elasticsearch")
    def test_verify_data_loading_mismatch(self, mock_es_class, dag):
        """Test verification with count mismatch"""
        mock_es = MagicMock()
        mock_es.ping.return_value = True
        mock_es.count.return_value = {'count': 3}  # Different from expected
        mock_es_class.return_value = mock_es
        
        load_result = {
            'loading_results': {
                'test_table': {
                    'index': 'malaria_test_table_2024_01',
                    'success_count': 5,  # Expected 5, got 3
                    'failed_count': 0
                }
            }
        }
        
        task = dag.get_task("verify_data_loading")
        result = task.python_callable(load_result)
        
        assert result['overall_success'] is False

    @patch("elasticsearch.Elasticsearch")
    def test_verify_all_malaria_data_comprehensive(self, mock_es_class, dag):
        """Test comprehensive malaria data verification"""
        mock_es = MagicMock()
        mock_es.ping.return_value = True
        
        # Mock comprehensive indices
        mock_es.indices.get_alias.return_value = {
            'malaria_hc_raw_bugesera_kamabuye_2024_01': {},
            'malaria_hc_data_gender_pos_2024_01': {},
            'malaria_weather_data_2024_01': {},
            'other_non_malaria_index': {}
        }
        
        mock_es.count.return_value = {'count': 150}
        mock_es_class.return_value = mock_es
        
        task = dag.get_task("verify_all_malaria_data")
        result = task.python_callable()
        
        assert result['connection_successful'] is True
        assert result['tables_expected'] == 9
        assert result['total_documents'] > 0
        assert 'success_rate' in result

# =============================================================================
# UTILITY AND HELPER FUNCTION TESTS
# =============================================================================

class TestUtilityFunctions:
    """Test internal utility functions for maximum coverage"""
    
    @patch("dags.malaria_HC_data_pipeline.PostgresHook")
    def test_get_postgres_hook_creation(self, mock_hook_class, dag):
        """Test PostgresHook creation within tasks"""
        mock_hook = MagicMock()
        mock_hook_class.return_value = mock_hook
        mock_hook.get_records.return_value = []
        
        with patch("dags.malaria_HC_data_pipeline.Variable.get", return_value="false"):
            task = dag.get_task("check_for_new_data")
            try:
                task.python_callable()
            except Exception:
                pass  # Expected for some operations
            
            # Verify hook was created
            mock_hook_class.assert_called()

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    @patch("dags.malaria_HC_data_pipeline.PostgresHook")
    def test_timestamp_query_building_variants(self, mock_hook_class, mock_variable_get, dag):
        """Test different timestamp column data types"""
        mock_variable_get.side_effect = lambda key, default: "false" if key == "enable_testing_mode" else default
        
        mock_hook = MagicMock()
        mock_hook_class.return_value = mock_hook
        
        # Test different data types
        data_types = [
            ("timestamp", "INTERVAL"),
            ("timestamp with time zone", "INTERVAL"),
            ("date", "CURRENT_DATE"),
            ("varchar", "LIKE"),
            ("text", "CASE"),
            ("unknown_type", "LENGTH")
        ]
        
        for data_type, expected_keyword in data_types:
            mock_hook.get_records.side_effect = [
                [("test_table",)],
                [("test_col", data_type)],
            ]
            mock_hook.get_first.side_effect = [(10,), (1,)]
            
            task = dag.get_task("check_for_new_data")
            result = task.python_callable()
            
            # Function should complete for all data types
            assert isinstance(result, bool)

# =============================================================================
# CONFIGURATION AND EDGE CASE TESTS
# =============================================================================

class TestConfiguration:
    """Test configuration validation and edge cases"""
    
    def test_base_patterns_comprehensive_coverage(self):
        """Test that base patterns cover all expected table types"""
        from dags.malaria_HC_data_pipeline import BASE_PATTERNS, EXPECTED_TABLES
        
        coverage_map = {}
        for table_name in EXPECTED_TABLES.keys():
            covered = False
            for pattern in BASE_PATTERNS:
                pattern_prefix = pattern.replace('%', '')
                if any(part in table_name for part in pattern_prefix.split('_')[:-1]):
                    covered = True
                    coverage_map[table_name] = pattern
                    break
            
            if not covered:
                coverage_map[table_name] = None
        
        uncovered = [table for table, pattern in coverage_map.items() if pattern is None]
        assert len(uncovered) == 0, f"Uncovered tables: {uncovered}"

    def test_constants_configuration(self):
        """Test all required constants are properly configured"""
        required_attrs = [
            'DEFAULT_ARGS', 'BASE_PATTERNS', 'TIMESTAMP_COLUMNS', 
            'EXPECTED_TABLES', 'POSTGRES_CONN_ID', 'ELASTICSEARCH_HOST'
        ]
        
        for attr in required_attrs:
            assert hasattr(dag_module, attr), f"Missing required constant: {attr}"
            value = getattr(dag_module, attr)
            assert value is not None, f"Constant {attr} is None"

    def test_timestamp_columns_priority_order(self):
        """Test timestamp column priority ordering"""
        from dags.malaria_HC_data_pipeline import TIMESTAMP_COLUMNS
        
        expected_order = [ 'updated_at', 'created_at']
        for i, expected_col in enumerate(expected_order):
            assert TIMESTAMP_COLUMNS[i] == expected_col, f"Wrong priority order at position {i}"

# =============================================================================
# PERFORMANCE AND INTEGRATION TESTS
# =============================================================================

class TestPerformanceAndIntegration:
    """Performance benchmarks and integration tests"""
    
    def test_dag_loading_performance(self, dag_bag):
        """Ensure DAG loads within acceptable time"""
        import time
        start_time = time.time()
        
        dag = dag_bag.get_dag("malaria_data_pipeline_v3")
        load_time = time.time() - start_time
        
        assert dag is not None
        assert load_time < 3.0, f"DAG took {load_time:.2f}s to load (limit: 3s)"

    def test_task_dependency_integrity(self, dag):
        """Test complete task dependency graph"""
        expected_dependencies = {
            "check_for_new_data": ["extract_malaria_data"],
            "extract_malaria_data": ["transform_for_elasticsearch"],
            "transform_for_elasticsearch": ["load_to_elasticsearch"],
            "load_to_elasticsearch": ["verify_data_loading", "verify_all_malaria_data"],
        }
        
        for task_id, expected_downstream in expected_dependencies.items():
            task = dag.get_task(task_id)
            actual_downstream = {t.task_id for t in task.downstream_list}
            assert set(expected_downstream) == actual_downstream

    @patch("dags.malaria_HC_data_pipeline.Variable.get")
    @patch("dags.malaria_HC_data_pipeline.PostgresHook")
    def test_full_pipeline_integration(self, mock_hook_class, mock_variable_get, dag):
        """Test complete pipeline flow integration"""
        mock_variable_get.side_effect = lambda key, default: "false" if key == "enable_testing_mode" else default
        
        mock_hook = MagicMock()
        mock_hook_class.return_value = mock_hook
        
        # Setup for check -> extract -> transform flow
        mock_hook.get_records.side_effect = [
            # check_for_new_data
            [("test_table",)], [("created_at", "timestamp")],
            # extract_malaria_data
            [("test_table",)], [(1, "data", "2024-01-01")], [("id",), ("data",), ("date",)],
            [], [], [], [], [], [], []
        ]
        mock_hook.get_first.side_effect = [(100,), (5,)]
        
        # Execute pipeline stages
        check_task = dag.get_task("check_for_new_data")
        extract_task = dag.get_task("extract_malaria_data")
        transform_task = dag.get_task("transform_for_elasticsearch")
        
        # Test the complete flow
        should_run = check_task.python_callable()
        assert should_run is True
        
        raw_data = extract_task.python_callable()
        assert isinstance(raw_data, dict)
        assert len(raw_data) > 0
        
        transformed_data = transform_task.python_callable(raw_data)
        assert isinstance(transformed_data, dict)
        assert len(transformed_data) > 0

# =============================================================================
# BASIC STRUCTURE TESTS
# =============================================================================

class TestDAGStructure:
    """Basic DAG structure and metadata tests"""
    
    def test_dag_import_errors(self, dag_bag):
        assert len(dag_bag.import_errors) == 0

    def test_dag_basic_properties(self, dag):
        assert dag is not None
        assert dag.dag_id == "malaria_data_pipeline_v3"
        assert dag.max_active_runs == 1
        assert dag.catchup is False

    @pytest.mark.parametrize("task_id", [
        "check_for_new_data", "extract_malaria_data", "transform_for_elasticsearch",
        "load_to_elasticsearch", "verify_data_loading", "verify_all_malaria_data"
    ])
    def test_all_tasks_exist(self, dag, task_id):
        task = dag.get_task(task_id)
        assert task is not None
        assert callable(task.python_callable)
        assert task.retries >= 0

    def test_dag_tags_and_metadata(self, dag):
        expected_tags = ["etl", "malaria", "postgresql", "elasticsearch", "fixed"]
        assert all(tag in dag.tags for tag in expected_tags)
        assert "malaria" in dag.description.lower()

# =============================================================================
# MARK PERFORMANCE TESTS
# =============================================================================

pytest.mark.performance = pytest.mark.skipif(
    os.environ.get("SKIP_PERFORMANCE_TESTS", "false").lower() == "true",
    reason="Skipping performance tests"
)
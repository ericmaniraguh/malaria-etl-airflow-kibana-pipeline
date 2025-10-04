# tests/test_postgres_extractor.py
"""
Tests for PostgreSQL data extractor - FIXED VERSION with proper mocking
"""

import pytest
import psycopg2
from unittest.mock import patch, MagicMock, call
import sys

# Add plugins to path
sys.path.append('plugins')

from malaria_operators.postgres_extractor import (
    extract_malaria_data, 
    _connect_to_postgres, 
    _extract_table_data
)


class TestPostgresExtractor:
    """Test PostgreSQL data extraction functionality"""

    def test_connect_to_postgres_success(self, mock_postgres_config):
        """Test successful PostgreSQL connection"""
        with patch('psycopg2.connect') as mock_connect:
            mock_connection = MagicMock()
            mock_connect.return_value = mock_connection
            
            result = _connect_to_postgres(mock_postgres_config)
            
            assert result == mock_connection
            mock_connect.assert_called_once_with(
                host='localhost',
                database='test_malaria_db',
                user='postgres',
                password='test',
                port=5432
            )

    def test_connect_to_postgres_failure(self, mock_postgres_config):
        """Test PostgreSQL connection failure"""
        with patch('psycopg2.connect') as mock_connect:
            mock_connect.side_effect = psycopg2.OperationalError("Connection failed")
            
            with pytest.raises(psycopg2.OperationalError):
                _connect_to_postgres(mock_postgres_config)

    def test_extract_table_data_success(self, gender_data_sample):
        """Test successful table data extraction"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        
        # Mock cursor to return sample data as RealDictRow objects
        mock_rows = [dict(row) for row in [
            {'year': 2023, 'gender': 'Male', 'positivity_rate': 0.15},
            {'year': 2023, 'gender': 'Female', 'positivity_rate': 0.18}
        ]]
        mock_cursor.fetchall.return_value = mock_rows
        
        table_config = {
            'columns': ['year', 'gender', 'positivity_rate'],
            'alias': 'test_table'
        }
        
        result = _extract_table_data(mock_conn, 'test_table', table_config)
        
        assert len(result) == 2
        assert result[0]['year'] == 2023
        assert result[0]['gender'] == 'Male'
        assert result[1]['gender'] == 'Female'
        
        # Verify SQL query was constructed correctly
        mock_cursor.execute.assert_called_once()
        executed_query = mock_cursor.execute.call_args[0][0]
        assert 'SELECT "year", "gender", "positivity_rate"' in executed_query
        assert 'FROM "test_table"' in executed_query
        assert 'LIMIT 10000' in executed_query

    def test_extract_table_data_empty_result(self):
        """Test table data extraction with no results"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = []
        
        table_config = {
            'columns': ['year', 'gender'],
            'alias': 'empty_table'
        }
        
        result = _extract_table_data(mock_conn, 'empty_table', table_config)
        
        assert result == []

    # SIMPLIFIED TEST - Just test that the function runs without mocking TARGET_TABLES
    @patch('malaria_operators.postgres_extractor._connect_to_postgres')
    @patch('malaria_config.database_config.get_postgres_config')
    def test_extract_malaria_data_runs_successfully(
        self,
        mock_get_config,
        mock_connect,
        mock_postgres_config,
        gender_data_sample
    ):
        """Test that extract_malaria_data runs without errors"""
        mock_get_config.return_value = mock_postgres_config
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        # Mock the actual table extraction to return our sample data
        with patch('malaria_operators.postgres_extractor._extract_table_data') as mock_extract:
            mock_extract.return_value = gender_data_sample
            
            result = extract_malaria_data()
            
            # Should return some data (the actual TARGET_TABLES will be used)
            assert result is not None
            assert isinstance(result, dict)
            # The result will contain the actual table aliases from your real TARGET_TABLES
            print(f"Extracted data keys: {list(result.keys())}")

    # TEST WITH FULL MOCK REPLACEMENT
    @patch('malaria_operators.postgres_extractor._connect_to_postgres')
    @patch('malaria_config.database_config.get_postgres_config')  
    def test_extract_malaria_data_with_mock_tables(
        self,
        mock_get_config,
        mock_connect,
        mock_postgres_config,
        gender_data_sample
    ):
        """Test malaria data extraction with completely mocked TARGET_TABLES"""
        mock_get_config.return_value = mock_postgres_config
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        # Create a mock TARGET_TABLES that will be injected
        mock_target_tables = {
            'test_table_1': {
                'columns': ['year', 'gender', 'positivity_rate'],
                'alias': 'gender_data',
                'description': 'Test gender data'
            },
            'test_table_2': {
                'columns': ['year', 'month', 'cases'],
                'alias': 'monthly_data', 
                'description': 'Test monthly data'
            }
        }

        # Patch the TARGET_TABLES at the module level where it's imported
        with patch.dict('malaria_config.table_config.TARGET_TABLES', mock_target_tables, clear=True):
            with patch('malaria_operators.postgres_extractor._extract_table_data') as mock_extract:
                mock_extract.return_value = gender_data_sample
                
                result = extract_malaria_data()
                
                assert result is not None
                assert 'gender_data' in result
                assert 'monthly_data' in result
                assert result['gender_data']['record_count'] == 3

    @patch('malaria_operators.postgres_extractor._connect_to_postgres')
    @patch('malaria_config.database_config.get_postgres_config')
    def test_extract_malaria_data_connection_failure(
        self,
        mock_get_config,
        mock_connect,
        mock_postgres_config
    ):
        """Test malaria data extraction with connection failure"""
        mock_get_config.return_value = mock_postgres_config
        mock_connect.side_effect = Exception("Database connection failed")
        
        with pytest.raises(Exception, match="Database connection failed"):
            extract_malaria_data()

    def test_extract_table_data_sql_injection_protection(self):
        """Test that table and column names are properly quoted to prevent SQL injection"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = []
        
        # Test with potentially problematic names
        table_config = {
            'columns': ['year', 'gender; DROP TABLE users; --'],
            'alias': 'test_table'
        }
        
        _extract_table_data(mock_conn, 'test_table', table_config)
        
        # Verify that column names are quoted
        executed_query = mock_cursor.execute.call_args[0][0]
        assert '"year"' in executed_query
        assert '"gender; DROP TABLE users; --"' in executed_query
        assert '"test_table"' in executed_query

    def test_extract_table_data_limit_applied(self):
        """Test that LIMIT is applied to prevent accidentally loading huge tables"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = []
        
        table_config = {
            'columns': ['col1'],
            'alias': 'test_table'
        }
        
        _extract_table_data(mock_conn, 'big_table', table_config)
        
        executed_query = mock_cursor.execute.call_args[0][0]
        assert 'LIMIT 10000' in executed_query

    def test_extract_table_data_with_cursor_exception(self):
        """Test _extract_table_data when cursor operations fail"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = psycopg2.ProgrammingError("Invalid SQL")
        
        table_config = {
            'columns': ['col1'],
            'alias': 'test_table'
        }
        
        with pytest.raises(psycopg2.ProgrammingError):
            _extract_table_data(mock_conn, 'bad_table', table_config)

    # TEST THE ACTUAL BEHAVIOR - Work with real table configuration
    @patch('malaria_operators.postgres_extractor._connect_to_postgres')
    @patch('malaria_config.database_config.get_postgres_config')
    def test_extract_malaria_data_with_real_table_config(
        self,
        mock_get_config,
        mock_connect,
        mock_postgres_config
    ):
        """Test extraction using the actual TARGET_TABLES configuration"""
        mock_get_config.return_value = mock_postgres_config
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        # Mock successful extraction for all tables
        with patch('malaria_operators.postgres_extractor._extract_table_data') as mock_extract:
            mock_extract.return_value = [
                {'test_col': 'test_value_1'},
                {'test_col': 'test_value_2'}
            ]
            
            result = extract_malaria_data()
            
            # Verify we get results using the real table configuration
            assert result is not None
            assert len(result) > 0
            
            # Print actual keys for debugging
            print(f"Actual result keys: {list(result.keys())}")
            
            # Test that each result has expected structure
            for alias, data in result.items():
                assert 'table_name' in data
                assert 'alias' in data
                assert 'description' in data
                assert 'columns' in data
                assert 'record_count' in data
                assert 'data' in data
                assert data['record_count'] == 2  # Our mock returns 2 records

    def test_extract_table_data_with_special_characters(self):
        """Test extraction handles special characters in data properly"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        
        # Mock data with special characters
        mock_rows = [
            {'name': 'Test with "quotes"', 'value': "Test with 'apostrophe'"},
            {'name': 'Test with\nnewline', 'value': 'Test with\ttab'},
        ]
        mock_cursor.fetchall.return_value = mock_rows
        
        table_config = {
            'columns': ['name', 'value'],
            'alias': 'special_chars_table'
        }
        
        result = _extract_table_data(mock_conn, 'special_table', table_config)
        
        assert len(result) == 2
        assert result[0]['name'] == 'Test with "quotes"'
        assert result[1]['value'] == 'Test with\ttab'
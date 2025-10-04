"""
Scalable table configuration for multi-area malaria data pipeline
Automatically discovers and processes data from any health center area
"""

# Base table patterns that work for ANY area
TABLE_PATTERNS = {
    'hc_raw': {
        'pattern': 'hc_raw_%',
        # 'columns': ['year', 'month', 'sector', 'village', 'age_group', 'gender', 'slide_status'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Raw malaria test data by demographics',
        'timestamp_column': 'created_at'
    },
    'hc_village_positivity': {
        'pattern': 'hc_data_village_pos_by_year_%',
        # 'columns': ['village','year', 'total_tests', 'positive_cases', 'negative_cases', 'positivity_rate', 'filter_sector'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Annual malaria testing statistics by village',
        'timestamp_column': 'created_at'
    },
    'hc_gender_positivity': {
        'pattern': 'hc_data_gender_pos_by_year_%',
        # 'columns': ['year', 'gender', 'positive_cases', 'negative_cases', 'positivity_rate', 'negativity_rate'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Gender-based positivity rates',
        'timestamp_column': 'created_at'
    },
    'hc_monthly_positivity': {
        'pattern': 'hc_data_monthly_positivity_%',
        # 'columns': ['year', 'month', 'month_name', 'total_tests', 'positive_cases', 'positivity_rate'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Monthly malaria positivity analytics',
        'timestamp_column': 'created_at'
    },
    'hc_yearly_statistics': {
        'pattern': 'hc_data_yearly_statist_%',
        # 'columns': ['year', 'positive_cases', 'negative_cases', 'positivity_rate', 'negativity_rate'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Yearly malaria statistics',
        'timestamp_column': 'created_at'
    },
    'hc_total_summary': {
        'pattern': 'hc_data_total_summary_%',
        # 'columns': ['total_records', 'total_positive_cases', 'total_negative_cases', 'filter_years'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Aggregate summary of malaria test results',
        'timestamp_column': 'created_at'
    },
    'boundaries': {
        'pattern': 'rwanda_boundaries_%',
        # 'columns': ['province_name', 'district_name', 'sector_name', 'cell_name', 'village_name', 'mean_slope', 'geometry_geojson', 'centroid_lat', 'centroid_lon'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Geographic boundaries with slope data',
        'timestamp_column': 'updated_at'
    },
    'api': {
        'pattern': 'hc_api_%',
        # 'columns': ['province', 'district', 'sector', 'year', 'api', 'risk_category', 'high_burden'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Annual Parasite Incidence data',
        'timestamp_column': 'created_at'
    },
    'weather': {
        'pattern': 'weather_%',
        # 'columns': ['year', 'month', 'monthly_precipitation', 'monthly_temperature'],
        'columns': [],  # Empty to allow dynamic discovery
        'description': 'Weather data (precipitation and temperature)',
        'timestamp_column': 'created_at'
    }
}

def discover_areas_from_database(hook):
    """Dynamically discover all areas from database table names."""
    try:
        # Look for all hc_raw tables to identify areas
        sql = """
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name LIKE 'hc_raw_%'
        """
        results = hook.get_records(sql)
        
        areas = []
        for row in results:
            table_name = row[0]
            # Extract area suffix (e.g., 'bugesera_kamabuye' from 'hc_raw_bugesera_kamabuye')
            area = table_name.replace('hc_raw_', '')
            if area and area not in areas:
                areas.append(area)
        
        return areas
    except Exception as e:
        import logging
        logging.error(f"Failed to discover areas: {e}")
        return []



def get_all_tables_for_area(hook, area: str):
    """Get all tables that exist for a specific area with special case handling."""
    tables = {}

    for table_type, config in TABLE_PATTERNS.items():
        # Standard pattern matching
        table_name = config['pattern'].replace('%', area)
        
        # Check if table exists
        try:
            exists_sql = f"""
                SELECT EXISTS (
                    SELECT FROM information_schema.tables 
                    WHERE table_name = '{table_name}'
                    AND table_schema = 'public'
                )
            """
            if hook.get_first(exists_sql)[0]:
                tables[table_name] = {
                    'columns': config['columns'],
                    'alias': f"{table_type}_{area}",
                    'description': f"{config['description']} - {area}",
                    'source_type': 'table',
                    'timestamp_column': config.get('timestamp_column', 'created_at'),
                    'area': area,
                    'table_type': table_type
                }
        except Exception as e:
            import logging
            logging.warning(f"Error checking table {table_name}: {e}")
            continue

    return tables

def get_all_tables(hook=None):
    """Get all tables across all discovered areas with special handling."""
    if hook is None:
        return {}

    all_tables = {}
    areas = discover_areas_from_database(hook)

    # Get standard tables by area
    for area in areas:
        area_tables = get_all_tables_for_area(hook, area)
        all_tables.update(area_tables)

    # SPECIAL HANDLING: Find non-standard tables that don't follow area pattern
    try:
        # Find weather tables with non-standard naming
        weather_sql = """
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name LIKE 'weather_%'
        """
        weather_results = hook.get_records(weather_sql)
        
        for row in weather_results:
            table_name = row[0]
            if table_name not in all_tables:  # Only add if not already found
                all_tables[table_name] = {
                    'columns': TABLE_PATTERNS['weather']['columns'],
                    'alias': f"weather_data_{table_name.split('_')[1] if len(table_name.split('_')) > 1 else 'unknown'}",
                    'description': f"Weather data - {table_name}",
                    'source_type': 'table',
                    'timestamp_column': 'created_at',
                    'area': 'special',
                    'table_type': 'weather'
                }
                import logging
                logging.info(f"Found non-standard weather table: {table_name}")
        
        # Find API tables (hc_api_ prefix instead of api_)
        api_sql = """
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name LIKE 'hc_api_%'
        """
        api_results = hook.get_records(api_sql)
        
        for row in api_results:
            table_name = row[0]
            if table_name not in all_tables:
                all_tables[table_name] = {
                    'columns': TABLE_PATTERNS['api']['columns'],
                    'alias': f"api_data_{table_name.replace('hc_api_', '')}",
                    'description': f"API data - {table_name}",
                    'source_type': 'table',
                    'timestamp_column': 'created_at',
                    'area': 'special',
                    'table_type': 'api'
                }
                import logging
                logging.info(f"Found API table: {table_name}")
                
    except Exception as e:
        import logging
        logging.error(f"Error finding special tables: {e}")

    return all_tables



def create_view_for_area(area: str):
    """Generate view configuration for a specific area."""
    view_name = f"hc_data_pos_per_village_with_geo_{area}"
    malaria_table = f"hc_data_village_pos_by_year_{area}"
    boundaries_table = f"rwanda_boundaries_{area}"
    
    return {
        'view_name': view_name,
        'columns': [
            'year', 'total_tests', 'positive_cases', 'negative_cases', 'positivity_rate',
            'original_village_name', 'province_name', 'district_name', 'sector_name',
            'cell_name', 'village_name', 'mean_slope', 'geometry_geojson',
            'centroid_lat', 'centroid_lon', 'updated_at'
        ],
        'alias': f"village_comprehensive_{area}",
        'description': f'Village malaria data with geographic information - {area}',
        'source_type': 'view',
        'area': area,
        'view_config': {
            'source_tables': {
                'malaria': malaria_table,
                'boundaries': boundaries_table
            },
            'view_sql': f"""
                SELECT 
                    m.year,
                    m.total_tests,
                    m.positive_cases,
                    m.negative_cases,
                    m.positivity_rate,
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
                FROM {malaria_table} m
                LEFT JOIN {boundaries_table} b
                    ON LOWER(TRIM(m.village)) = LOWER(TRIM(b.village_name))
                ORDER BY m.year, m.village
            """
        }
    }

def get_all_views(hook=None):
    """Get all views across all discovered areas."""
    if hook is None:
        return {}
    
    all_views = {}
    areas = discover_areas_from_database(hook)
    
    for area in areas:
        # Check if required source tables exist
        malaria_table = f"hc_data_village_pos_by_year_{area}"
        boundaries_table = f"rwanda_boundaries_{area}"
        
        try:
            malaria_exists = hook.get_first(f"""
                SELECT EXISTS (
                    SELECT FROM information_schema.tables 
                    WHERE table_name = '{malaria_table}'
                )
            """)[0]
            
            boundaries_exists = hook.get_first(f"""
                SELECT EXISTS (
                    SELECT FROM information_schema.tables 
                    WHERE table_name = '{boundaries_table}'
                )
            """)[0]
            
            if malaria_exists and boundaries_exists:
                view_config = create_view_for_area(area)
                all_views[view_config['view_name']] = view_config
        except Exception as e:
            import logging
            logging.warning(f"Cannot create view for area {area}: {e}")
            continue
    
    return all_views

def get_table_patterns():
    """Get list of table patterns for discovery."""
    return [config['pattern'] for config in TABLE_PATTERNS.values()]

def get_view_configurations(hook=None):
    """Legacy compatibility - returns views in old format."""
    views = get_all_views(hook)
    view_configs = {}
    
    for view_name, config in views.items():
        area = config.get('area', 'unknown')
        view_configs[f'village_comprehensive_{area}'] = {
            'view_name': view_name,
            'source_tables': config['view_config']['source_tables'],
            'view_sql': config['view_config']['view_sql'],
            'description': config['description'],
            'permissions': ['kibana_user', 'analyst_role', 'dashboard_user']
        }
    
    return view_configs

# Export for backward compatibility with DAG
TARGET_TABLES = {}

def get_expected_tables(hook=None):
    """
    Get expected tables for verification.
    Returns a dict of table_name: description for all discovered tables and views.
    """
    if hook is None:
        # Return hardcoded fallback for parse-time imports
        return {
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
    
    expected = {}
    
    # Get all tables
    all_tables = get_all_tables(hook)
    for table_name, config in all_tables.items():
        expected[table_name] = config.get('description', f"Table: {table_name}")
    
    # Get all views
    all_views = get_all_views(hook)
    for view_name, config in all_views.items():
        expected[view_name] = config.get('description', f"View: {view_name}")
    
    return expected

# For backward compatibility - provide a static dict at module level
EXPECTED_TABLES = get_expected_tables(hook=None)
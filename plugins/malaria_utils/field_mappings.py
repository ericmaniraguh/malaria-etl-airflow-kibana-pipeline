


def get_field_mapping():
    """Define Elasticsearch field mappings for malaria and administrative tables"""
    return {
        'properties': {
            # Metadata fields
            'table_alias': {'type': 'keyword'},
            'table_name': {'type': 'keyword'},
            'record_id': {'type': 'integer'},
            '@timestamp': {'type': 'date'},
            'extracted_at': {'type': 'date'},
            
            # Pipeline metadata (ADD THESE)
            'source_table': {'type': 'keyword'},
            'source_type': {'type': 'keyword'},
            'pipeline_run': {'type': 'keyword'},
            'extraction_method': {'type': 'keyword'},
            
            # Time fields
            'year': {'type': 'integer'},
            'month': {'type': 'keyword'},
            'month_name': {'type': 'keyword'},
            
            # Geographic fields
            'village': {'type': 'text', 'fields': {'keyword': {'type': 'keyword'}}},  # Changed to support search
            'original_village_name': {'type': 'text', 'fields': {'keyword': {'type': 'keyword'}}},  # ADD THIS
            'district': {'type': 'keyword'},
            'sector': {'type': 'keyword'},
            'filter_district': {'type': 'keyword'},
            'filter_sector': {'type': 'keyword'},
            
            # Administrative hierarchy
            'country': {'type': 'keyword'},
            'province_name': {'type': 'keyword'},
            'district_name': {'type': 'keyword'},
            'sector_name': {'type': 'keyword'},
            'cell_name': {'type': 'keyword'},
            'village_name': {'type': 'keyword'},
            'source_collection': {'type': 'keyword'},

            # Demographics
            'gender': {'type': 'keyword'},
            'age_grp': {'type': 'keyword'},
            'filter_years': {'type': 'keyword'},
            
            # Test results
            'slide_status': {'type': 'keyword'},
            'risk_category': {'type': 'keyword'},
            
            # Numeric data - Malaria rates and cases
            'positivity_rate': {'type': 'float'},
            'negativity_rate': {'type': 'float'},
            'positity_rate': {'type': 'float'},  # ADD THIS (alias used in view)
            'positive_cases': {'type': 'integer'},
            'negative_cases': {'type': 'integer'},
            'total_cases': {'type': 'integer'},
            'total_tests': {'type': 'integer'},
            'api': {'type': 'float'},
            
            # Weather data fields
            'monthly_precipitation': {'type': 'float'},
            'monthly_temperature': {'type': 'float'},
            'prec_station': {'type': 'keyword'},
            'temp_station': {'type': 'keyword'},
            
            # Summary fields
            'total_records': {'type': 'integer'},
            'total_positive_cases': {'type': 'integer'},
            'total_negative_cases': {'type': 'integer'},
            'overall_pos_rate': {'type': 'float'},
            
            # Geospatial data for administrative boundaries
            'geometry': {'type': 'geo_shape'},
            'centroid': {'type': 'object', 'enabled': True},
            
            # Geo-points for mapping
            'location': {'type': 'geo_point'},
            'admin_location': {'type': 'geo_point'},

            # Slope fields
            'mean_slope': {'type': 'float'},

            # Complex objects / geometry - CRITICAL FOR YOUR VIEW
            'centroid_lat': {'type': 'float'},  
            'centroid_lon': {'type': 'float'},  
            'geometry_geojson': {'type': 'geo_shape'},
            
            # Date fields (ADD THIS for updated_at from view)
            'updated_at': {'type': 'date'},
            'created_at': {'type': 'date'}
        }
    }



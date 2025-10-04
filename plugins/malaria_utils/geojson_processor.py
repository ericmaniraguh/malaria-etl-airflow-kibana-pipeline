
# """
# Simplified GeoJSON and data processing utilities
# Handles administrative boundary data only (removed slope processing)
# """

"""
GeoJSON processing utilities
"""

import json
import logging

logger = logging.getLogger(__name__)

def process_record_fields(record, table_alias):
    """Process record fields with GeoJSON support"""
    processed_record = {}
    
    for key, value in record.items():
        # Handle GeoJSON fields
        if key in ['geometry', 'geometry_geojson', 'original_geometry']:
            processed_record[key] = _process_geojson_field(value)
        # Handle coordinate fields
        elif key in ['centroid_lat', 'centroid_lon', 'feature_centroid_lat', 'feature_centroid_lon']:
            processed_record[key] = _process_coordinate_field(value)
        # Handle regular fields
        else:
            processed_record[key] = value
    
    return processed_record

def _process_geojson_field(value):
    """Process GeoJSON field"""
    if value is None:
        return None
    
    # If it's already a dict, return as is
    if isinstance(value, dict):
        return value
    
    # If it's a string, try to parse as JSON
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            logger.warning(f"Invalid GeoJSON string: {value[:100]}...")
            return None
    
    return value

def _process_coordinate_field(value):
    """Process coordinate field"""
    if value is None:
        return None
    
    try:
        return float(value)
    except (ValueError, TypeError):
        logger.warning(f"Invalid coordinate value: {value}")
        return None

# Save as: ./plugins/malaria_utils/field_mappings.py
"""
Elasticsearch field mappings
"""

def get_field_mapping():
    """Get Elasticsearch field mapping for malaria data"""
    return {
        "properties": {
            "table_alias": {"type": "keyword"},
            "table_name": {"type": "keyword"},
            "record_id": {"type": "integer"},
            "@timestamp": {"type": "date"},
            "extracted_at": {"type": "date"},
            
            # Geographic fields
            "geometry": {"type": "geo_shape"},
            "geometry_geojson": {"type": "geo_shape"},
            "original_geometry": {"type": "geo_shape"},
            "centroid_lat": {"type": "float"},
            "centroid_lon": {"type": "float"},
            "feature_centroid_lat": {"type": "float"},
            "feature_centroid_lon": {"type": "float"},
            
            # Location fields
            "province_name": {"type": "keyword"},
            "district_name": {"type": "keyword"},
            "sector_name": {"type": "keyword"},
            "cell_name": {"type": "keyword"},
            "village_name": {"type": "keyword"},
            "village": {"type": "keyword"},
            
            # Time fields
            "year": {"type": "integer"},
            "month": {"type": "integer"},
            "month_name": {"type": "keyword"},
            
            # Health data fields
            "gender": {"type": "keyword"},
            "age_grp": {"type": "keyword"},
            "slide_status": {"type": "keyword"},
            "positivity_rate": {"type": "float"},
            "negativity_rate": {"type": "float"},
            "positivity_cases": {"type": "integer"},
            "negativity_cases": {"type": "integer"},
            "positive_cases": {"type": "integer"},
            "total_tests": {"type": "integer"},
            "total_cases": {"type": "integer"},
            
            # Weather fields
            "monthly_precipitation": {"type": "float"},
            "monthly_temperature": {"type": "float"},
            
            # API and risk fields
            "api": {"type": "float"},
            "risk_category": {"type": "keyword"},
            
            # Slope fields
            "mean_slope": {"type": "float"},
            "max_slope": {"type": "float"},
            "min_slope": {"type": "float"},
            "slope_class": {"type": "keyword"},
            "slope_value": {"type": "float"},
            
            # Summary fields
            "total_records": {"type": "integer"},
            "total_positivity_cases": {"type": "integer"},
            "total_negativity_cases": {"type": "integer"},
            "overall_pos_rate": {"type": "float"},
            
            # Default for any unmapped fields
            "*": {"type": "text"}
        }
    }

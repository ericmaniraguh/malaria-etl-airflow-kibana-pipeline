# ======================================
# FILE: plugins/malaria_utils/data_cleaner.py (FIXED)
# ======================================
"""
Data cleaning utilities for JSON serialization with robust GeoJSON handling
"""

import pandas as pd
from datetime import datetime
import copy
import logging
import json

logger = logging.getLogger(__name__)

def clean_for_json(data):
    """Recursively clean data to make it JSON serializable"""
    if isinstance(data, dict):
        return {key: clean_for_json(value) for key, value in data.items()}
    elif isinstance(data, list):
        return [clean_for_json(item) for item in data]
    else:
        return clean_value(data)

def clean_value(value):
    """Clean individual values for JSON serialization"""
    if pd.isna(value):
        return None
    elif isinstance(value, pd.Timestamp):
        return value.isoformat()
    elif isinstance(value, datetime):
        return value.isoformat()
    elif isinstance(value, pd.Timedelta):
        return str(value)
    elif isinstance(value, (pd.Int64Dtype, pd.Float64Dtype)):
        return str(value)
    elif isinstance(value, (memoryview, bytes)):
        return str(value)
    elif hasattr(value, 'item'):
        try:
            return value.item()
        except (ValueError, OverflowError):
            return str(value)
    else:
        return value


def clean_geojson(value):
    """
    Clean and normalize geometry into valid GeoJSON for Elasticsearch.
    Handles: dict objects, JSON strings, WKT strings, and strips Z coordinates.
    
    Returns None if geometry is invalid rather than raising exceptions.
    """
    try:
        if value is None:
            return None
            
        # Case 1: Already a dict (most common from PostgreSQL JSON/JSONB)
        if isinstance(value, dict):
            return _clean_geojson_dict(value)
        
        # Case 2: JSON string from PostgreSQL
        if isinstance(value, str):
            # Try parsing as JSON first
            try:
                parsed = json.loads(value)
                if isinstance(parsed, dict):
                    return _clean_geojson_dict(parsed)
            except (json.JSONDecodeError, TypeError):
                pass
            
            # Try WKT format (fallback)
            if value.strip().upper().startswith(
                ("POLYGON", "MULTIPOLYGON", "POINT", "LINESTRING", "MULTIPOINT", "MULTILINESTRING")
            ):
                try:
                    from shapely import wkt
                    from shapely.geometry import mapping
                    geom = wkt.loads(value)
                    geojson_dict = mapping(geom)
                    return _clean_geojson_dict(geojson_dict)
                except ImportError:
                    logger.warning("Shapely not available for WKT parsing")
                    return None
                except Exception as e:
                    logger.warning(f"WKT parsing failed: {e}")
                    return None
        
        logger.warning(f"Unsupported geometry type: {type(value)}")
        return None
        
    except Exception as e:
        logger.warning(f"Geometry cleaning failed: {e}")
        return None


def _clean_geojson_dict(geojson_dict):
    """
    Clean a GeoJSON dictionary:
    - Validate structure
    - Strip Z coordinates (Elasticsearch geo_shape requires 2D only)
    - Ensure proper formatting
    """
    if not isinstance(geojson_dict, dict):
        return None
    
    # Validate GeoJSON structure
    if "type" not in geojson_dict or "coordinates" not in geojson_dict:
        logger.warning(f"Invalid GeoJSON structure: missing 'type' or 'coordinates'")
        return None
    
    # Valid GeoJSON types for Elasticsearch
    valid_types = {
        "Point", "LineString", "Polygon", 
        "MultiPoint", "MultiLineString", "MultiPolygon",
        "GeometryCollection"
    }
    
    if geojson_dict["type"] not in valid_types:
        logger.warning(f"Invalid GeoJSON type: {geojson_dict['type']}")
        return None
    
    # Create cleaned copy
    cleaned = copy.deepcopy(geojson_dict)
    
    # Strip Z coordinates recursively
    cleaned["coordinates"] = _strip_z_coordinates(cleaned["coordinates"])
    
    # Validate coordinates are not empty
    if not cleaned["coordinates"]:
        logger.warning("Empty coordinates after cleaning")
        return None
    
    return cleaned


def _strip_z_coordinates(coords):
    """
    Recursively strip Z values from coordinates.
    Handles all GeoJSON coordinate structures:
    - Point: [lon, lat] or [lon, lat, z]
    - LineString: [[lon, lat], ...] or [[lon, lat, z], ...]
    - Polygon: [[[lon, lat], ...], ...] or [[[lon, lat, z], ...], ...]
    - Multi*: nested versions of above
    """
    if not coords:
        return coords
    
    # Base case: coordinate pair [lon, lat] or [lon, lat, z]
    if isinstance(coords, (list, tuple)) and len(coords) >= 2:
        # Check if this is a coordinate pair (numbers)
        if all(isinstance(c, (int, float)) for c in coords[:2]):
            return list(coords[:2])  # Keep only lon, lat
    
    # Recursive case: nested structure
    if isinstance(coords, (list, tuple)):
        return [_strip_z_coordinates(c) for c in coords]
    
    return coords


def validate_geojson_for_elasticsearch(geojson_dict):
    """
    Validate that GeoJSON meets Elasticsearch geo_shape requirements.
    Returns (is_valid, error_message)
    """
    if not geojson_dict:
        return False, "Geometry is None"
    
    if not isinstance(geojson_dict, dict):
        return False, f"Geometry must be dict, got {type(geojson_dict)}"
    
    if "type" not in geojson_dict:
        return False, "Missing 'type' field"
    
    if "coordinates" not in geojson_dict:
        return False, "Missing 'coordinates' field"
    
    # Check coordinate dimensions
    coords = geojson_dict["coordinates"]
    if not _validate_coordinates_2d(coords):
        return False, "Coordinates contain Z values or invalid structure"
    
    return True, None


def _validate_coordinates_2d(coords):
    """Validate that all coordinates are 2D (no Z values)"""
    if not coords:
        return True
    
    # Base case: coordinate pair
    if isinstance(coords, (list, tuple)) and len(coords) >= 2:
        if all(isinstance(c, (int, float)) for c in coords[:2]):
            return len(coords) == 2  # Must be exactly 2D
    
    # Recursive case
    if isinstance(coords, (list, tuple)):
        return all(_validate_coordinates_2d(c) for c in coords)
    
    return True


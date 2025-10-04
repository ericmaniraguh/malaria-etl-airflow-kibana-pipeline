"""
Unit tests for geojson_processor and field_mappings modules
"""

import json
import pytest

from malaria_utils import geojson_processor
from malaria_utils import field_mappings


class TestGeoJSONProcessor:
    """Tests for geojson_processor utilities"""

    def test_process_record_fields_geojson_str(self):
        record = {"geometry": '{"type":"Point","coordinates":[30.1, -1.95]}'}
        result = geojson_processor.process_record_fields(record, "test_alias")
        assert isinstance(result["geometry"], dict)
        assert result["geometry"]["type"] == "Point"

    def test_process_record_fields_geojson_dict(self):
        record = {"geometry_geojson": {"type": "Polygon", "coordinates": []}}
        result = geojson_processor.process_record_fields(record, "test_alias")
        assert result["geometry_geojson"]["type"] == "Polygon"

    def test_process_record_fields_invalid_geojson(self, caplog):
        record = {"geometry": "not_a_json"}
        result = geojson_processor.process_record_fields(record, "test_alias")
        assert result["geometry"] is None
        assert "Invalid GeoJSON string" in caplog.text

    def test_process_record_fields_coordinates_valid(self):
        record = {"centroid_lat": "1.234", "centroid_lon": 30.567}
        result = geojson_processor.process_record_fields(record, "test_alias")
        assert isinstance(result["centroid_lat"], float)
        assert result["centroid_lat"] == 1.234
        assert result["centroid_lon"] == 30.567

    def test_process_record_fields_coordinates_invalid(self, caplog):
        record = {"feature_centroid_lat": "not_a_number"}
        result = geojson_processor.process_record_fields(record, "test_alias")
        assert result["feature_centroid_lat"] is None
        assert "Invalid coordinate value" in caplog.text

    def test_process_record_fields_regular_fields(self):
        record = {"province_name": "Eastern Province", "year": 2023}
        result = geojson_processor.process_record_fields(record, "test_alias")
        assert result["province_name"] == "Eastern Province"
        assert result["year"] == 2023

    def test_process_geojson_field_none(self):
        assert geojson_processor._process_geojson_field(None) is None

    def test_process_coordinate_field_valid_and_invalid(self, caplog):
        assert geojson_processor._process_coordinate_field("42.5") == 42.5
        assert geojson_processor._process_coordinate_field(None) is None
        result = geojson_processor._process_coordinate_field("bad")
        assert result is None
        assert "Invalid coordinate value" in caplog.text


class TestFieldMappings:
    """Tests for field_mappings utilities"""

    def test_get_field_mapping_structure(self):
        mapping = field_mappings.get_field_mapping()
        assert "properties" in mapping
        props = mapping["properties"]

        # Check a few expected keys
        assert "geometry" in props
        assert props["geometry"]["type"] == "geo_shape"

        assert "centroid_lat" in props
        assert props["centroid_lat"]["type"] == "float"

        assert "table_alias" in props
        assert props["table_alias"]["type"] == "keyword"

    def test_get_field_mapping_all_fields_are_dicts(self):
        mapping = field_mappings.get_field_mapping()
        for field, definition in mapping["properties"].items():
            assert isinstance(definition, dict)
            assert "type" in definition

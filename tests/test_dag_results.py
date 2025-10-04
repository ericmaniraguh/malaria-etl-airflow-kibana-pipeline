

import json
import os
import pytest

@pytest.fixture
def xcom_results():
    path = os.path.join("tests", "fixtures", "results_from.json")
    if not os.path.exists(path):
        pytest.skip(f"Fixture file missing: {path}")
    with open(path) as f:
        return json.load(f)

def test_extract_contains_expected_table(xcom_results):
    # Instead of looking for "extract_malaria_data"
    assert "api_data_district_bugesera" in xcom_results
    assert "hc_data_gender_pos_by_year_bugesera_kamabuye" in xcom_results

def test_transform_adds_metadata(xcom_results):
    # Adjust based on your JSON structure
    gender_records = xcom_results["hc_data_gender_pos_by_year_bugesera_kamabuye"]["documents"]
    for record in gender_records:
        assert "_id" in record or "year" in record

def test_extract_contains_expected_table(xcom_results):
    # Instead of looking for "extract_malaria_data"
    assert "api_data_district_bugesera" in xcom_results
    assert "hc_data_gender_pos_by_year_bugesera_kamabuye" in xcom_results

def test_transform_adds_metadata(xcom_results):
    # Adjust based on your JSON structure
    gender_records = xcom_results["hc_data_gender_pos_by_year_bugesera_kamabuye"]["documents"]
    for record in gender_records:
        assert "_id" in record or "year" in record

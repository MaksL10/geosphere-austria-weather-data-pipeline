import pytest
from src.transformer import transform_document

def test_transform_document_normal(mock_raw_doc):
    result = transform_document(mock_raw_doc)
    assert len(result) == 1
    assert result[0]["station_id"] == "6"
    assert result[0]["TL"] == 26.4
    assert result[0]["SH"] is None
    assert result[0]["tl_flag"] == 12
    assert result[0]["sh_flag"] is None

def test_transform_empty(mock_empty_doc):
    result = transform_document(mock_empty_doc)
    assert result == []

def test_invalid_flag_sets_value_to_none(mock_raw_doc):
    parameters = mock_raw_doc["features"][0]["properties"]["parameters"]
    parameters["tl_flag"]["data"] = [0]

    result = transform_document(mock_raw_doc)

    assert result[0]["TL"] is None
    assert result[0]["tl_flag"] == 0

def test_missing_flag_sets_value_to_none(mock_raw_doc):
    parameters = mock_raw_doc["features"][0]["properties"]["parameters"]
    del parameters["tl_flag"]

    result = transform_document(mock_raw_doc)

    assert result[0]["TL"] is None
    assert result[0]["tl_flag"] is None
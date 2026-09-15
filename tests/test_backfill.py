import pytest
from datetime import date, timedelta
from src.backfill import get_limits, create_chunks

def test_get_limits_negative():
    end = date.today()
    start = end - timedelta(days=180)
    count_stations = 5
    count_parameters = 12
    requests_interval = 10
    result = get_limits(start, end, count_stations, count_parameters, requests_interval)
    assert result == "bad"

def test_get_limits_positive():
    end = date.today()
    start = end - timedelta(days=60)
    count_stations = 5
    count_parameters = 12
    requests_interval = 10
    result = get_limits(start, end, count_stations, count_parameters, requests_interval)
    assert result == "good"

def test_create_chunks_no_gaps():
    start = date(2026, 2, 14)
    end = date(2026, 8, 13)

    chunks = create_chunks(start, end)

    for i in range(len(chunks) - 1):
        assert chunks[i][1] == chunks[i + 1][0]

def test_create_chunks_respects_end_date():
    start = date(2026, 2, 14)
    end = date(2026, 3, 1)

    chunks = create_chunks(start, end)

    assert chunks[-1][1] == end
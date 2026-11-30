import pytest

from pipeline.main import validate_month


def test_validate_month_accepts_calendar_month():
    assert validate_month("2024-01") == "2024-01"
    assert validate_month("2024-12") == "2024-12"


@pytest.mark.parametrize("month", ["2024-13", "2024-00", "202401", "24-01", ""])
def test_validate_month_rejects_invalid_values(month):
    with pytest.raises(ValueError):
        validate_month(month)

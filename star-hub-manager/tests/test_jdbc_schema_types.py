import pytest
from app.services.jdbc_sources import _sql_column_type


@pytest.mark.parametrize("code,expected", [(8, "BIGINT"), (253, "STRING"), (12, "TIMESTAMP")])
def test_sql_output_registers_warehouse_type_names_instead_of_dbapi_codes(code, expected):
    assert _sql_column_type(("value", code, None, 20, 20, 0, True)) == expected


def test_sql_decimal_preserves_scale_without_treating_display_width_as_precision():
    assert _sql_column_type(("amount", 246, None, 12, 12, 2, True)) == "DECIMAL(38,2)"


def test_unknown_sql_type_cannot_be_registered_as_an_arbitrary_number():
    with pytest.raises(ValueError, match="explicit supported cast"):
        _sql_column_type(("value", 255, None, 20, 20, 0, True))

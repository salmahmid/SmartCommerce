import pytest

from data_engineering.common.identity import excel_row_number, source_row_id


def test_source_row_id_ignores_the_directory_and_is_stable():
    left = source_row_id("/tmp/raw/online_retail_II.xlsx", "Year 2010-2011", 1)
    right = source_row_id("online_retail_II.xlsx", "Year 2010-2011", 1)
    again = source_row_id("online_retail_II.xlsx", "Year 2010-2011", 1)
    other = source_row_id("online_retail_II.xlsx", "Year 2009-2010", 1)
    assert left == right == again
    assert left != other
    assert len(left) == 64


def test_excel_row_number_counts_the_header():
    assert excel_row_number(1) == 2
    with pytest.raises(ValueError):
        source_row_id("online_retail_II.xlsx", "Year 2010-2011", 0)

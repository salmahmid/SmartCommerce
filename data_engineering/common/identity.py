import hashlib
from pathlib import Path


def source_file_name(source_file: str) -> str:
    return Path(source_file).name


def source_row_id(source_file: str, source_sheet: str, source_row_number: int) -> str:
    """Stable identity of one source line.

    The id is a SHA-256 of ``file name|sheet|row``. Row numbers start at 1
    for the first data row. The header is not a data row. The directory of
    the file is ignored so the id survives a move of the workbook.
    """
    row_number = int(source_row_number)
    if row_number < 1:
        raise ValueError("source_row_number starts at 1 for the first data row")
    material = f"{source_file_name(source_file)}|{source_sheet}|{row_number}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def excel_row_number(source_row_number: int) -> int:
    """Excel row when pandas reads the first sheet row as the header."""
    return int(source_row_number) + 1

"""Read transaction uploads into the same rows used by the CSV preview."""

import csv
import io
import zipfile
from datetime import date, datetime
from pathlib import Path


MAX_FILE_BYTES = 4 * 1024 * 1024
MAX_ROWS = 5000
MAX_COLUMNS = 128
MAX_CELLS = 200_000


class UploadError(ValueError):
    pass


def _collect(rows):
    result = []
    cells = 0
    for index, row in enumerate(rows, start=1):
        cells += len(row)
        if index > MAX_ROWS or len(row) > MAX_COLUMNS or cells > MAX_CELLS:
            raise UploadError("Split the statement into smaller files (5,000 rows, 128 columns and 200,000 cells per file).")
        values = []
        for value in row:
            if isinstance(value, datetime):
                value = value.date()
            if isinstance(value, date):
                value = value.isoformat()
            text = "" if value is None else str(value).strip()
            if "\x00" in text or len(text) > 8192:
                raise UploadError("A cell contains unsupported text. Check the file format and cell contents.")
            values.append(text)
        if any(values):
            result.append(values)
    if not result:
        raise UploadError("The file or selected worksheet is empty.")
    return result


def _sheet_name(visible, requested):
    if requested and requested in visible:
        return requested
    if requested or not visible:
        raise UploadError("Choose a visible worksheet. Available sheets: " + ", ".join(visible[:20]))
    return visible[0]


def _read_xlsx(data, requested):
    from openpyxl import load_workbook

    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        members = archive.infolist()
        if len(members) > 512 or sum(item.file_size for item in members) > 16 * 1024 * 1024:
            raise UploadError("This workbook is too large to unpack. Export the transaction sheet as CSV.")
    workbook = load_workbook(io.BytesIO(data), read_only=True, data_only=True, keep_links=False)
    try:
        visible = [sheet.title for sheet in workbook.worksheets if sheet.sheet_state == "visible"]
        name = _sheet_name(visible, requested)
        sheet = workbook[name]
        # Export tools sometimes write an incorrect used range. Count actual rows and cells.
        sheet.reset_dimensions()
        return _collect(sheet.values), name
    finally:
        workbook.close()


def _read_xls(data, requested):
    import xlrd

    workbook = xlrd.open_workbook(file_contents=data, on_demand=True, ragged_rows=True)
    try:
        # xlrd exposes worksheet visibility on the loaded sheet.
        for index, name in enumerate(workbook.sheet_names()):
            if requested and requested != name:
                continue
            sheet = workbook.sheet_by_index(index)
            if sheet.visibility:
                workbook.unload_sheet(index)
                continue
            if sheet.nrows > MAX_ROWS or sheet.ncols > MAX_COLUMNS:
                raise UploadError("Split the worksheet into at most 5,000 rows and 128 columns.")

            def values(row):
                return [
                    xlrd.xldate_as_datetime(cell.value, workbook.datemode)
                    if cell.ctype == xlrd.XL_CELL_DATE else
                    "#ERROR" if cell.ctype == xlrd.XL_CELL_ERROR else cell.value
                    for cell in row
                ]

            return _collect(values(sheet.row(i)) for i in range(sheet.nrows)), name
        raise UploadError("Choose a visible worksheet by its exact tab name.")
    finally:
        workbook.release_resources()


def read_transactions(upload, worksheet=""):
    extension = Path(upload.filename or "").suffix.lower()
    data = upload.stream.read(MAX_FILE_BYTES + 1)
    if len(data) > MAX_FILE_BYTES:
        raise UploadError("Choose a file under 4 MiB or split the statement.")
    if extension not in {".csv", ".xls", ".xlsx"}:
        raise UploadError("Choose a CSV, XLS or XLSX file.")
    if extension == ".csv":
        for encoding in ("utf-8-sig", "cp1252", "latin-1"):
            try:
                content = data.decode(encoding)
                break
            except UnicodeDecodeError:
                continue
        try:
            sample = content[:8192]
            try:
                delimiter = csv.Sniffer().sniff(sample, delimiters=",;\t").delimiter
            except csv.Error:
                delimiter = ","
            return _collect(csv.reader(io.StringIO(content, newline=""), delimiter=delimiter)), ""
        except csv.Error as exc:
            raise UploadError("The CSV could not be read. Check its delimiter and quoted fields.") from exc
    try:
        reader = _read_xlsx if extension == ".xlsx" else _read_xls
        return reader(data, worksheet.strip())
    except (UploadError, ImportError):
        raise
    except Exception as exc:
        # Both workbook libraries raise several different exceptions for invalid input.
        raise UploadError("Could not read the workbook. Save an unencrypted Excel file or export the sheet as CSV.") from exc

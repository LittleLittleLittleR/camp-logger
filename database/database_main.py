import os
import shutil
from collections import Counter
from pathlib import Path
from datetime import datetime, timedelta
from dotenv import load_dotenv
from .sheets.sheets_main import GoogleSheets
from .SQLite.execute import (
  DB_PATH,
  list_tables,
  read_table,
  replace_table,
  get_db_last_modified_timestamp,
  get_sync_meta,
  set_sync_meta,
  resolve_db_path,
)

load_dotenv()

INTERNAL_WRITE_SKEW_SECONDS = 5


def _clean_env(value):
  """Normalize .env values by trimming spaces and surrounding quotes."""
  if value is None:
    return None
  return value.strip().strip('"').strip("'")


def _parse_iso(ts):
  if not ts:
    return None
  try:
    normalized = ts.replace('Z', '+00:00')
    return datetime.fromisoformat(normalized)
  except (ValueError, AttributeError):
    return None


def _is_external_edit(last_modified, python_last_write):
  """Return True when last_modified is meaningfully newer than Python's last write."""
  if not last_modified:
    return False
  if not python_last_write:
    return True

  return last_modified > (python_last_write + timedelta(seconds=INTERNAL_WRITE_SKEW_SECONDS))


def _classify_edit_source(last_modified, python_last_write):
  """Classify the latest edit source as external/internal_sync/none/unknown."""
  if not last_modified:
    return 'none'
  if not python_last_write:
    return 'external_or_unknown'
  if _is_external_edit(last_modified, python_last_write):
    return 'external'
  return 'internal_sync'


class SheetDataLossError(RuntimeError):
  """Raised when an export would erase data that exists only in Google Sheets."""


def _row_keys(columns, rows, by_id):
  """Count rows by id (or by full content if by_id is False or the id is blank), ignoring blank rows."""
  keys = Counter()
  for row in rows:
    record = {
      column: str(value)
      for column, value in zip(columns, row)
      if value is not None and str(value) != ''
    }
    if record:
      row_id = record.get('id') if by_id else None
      keys[row_id or tuple(sorted(record.items()))] += 1
  return keys


def _describe_sheet_data_loss(sheet_columns, sheet_rows, db_columns, db_rows, allow_updates):
  """
  Describe what overwriting a sheet tab with a database table would erase, or return None.

  With allow_updates, a row with the same id in both places may change. Without it, any changed row counts.
  """
  lost_columns = []
  for index, column in enumerate(sheet_columns):
    if not any(row[index] for row in sheet_rows):
      continue
    if not column:
      lost_columns.append('(no header, add one first)')
    elif column in sheet_columns[:index]:
      lost_columns.append(f'{column} (repeated header, rename it first)')
    elif column not in db_columns:
      lost_columns.append(column)
  if lost_columns:
    return 'column(s) ' + ', '.join(lost_columns)

  sheet_keys = _row_keys(sheet_columns, sheet_rows, by_id=allow_updates)
  lost_rows = sum((sheet_keys - _row_keys(db_columns, db_rows, by_id=allow_updates)).values())
  return f'{lost_rows} row(s)' if lost_rows else None


class DatabaseManager:
  def __init__(self):
    self.sheet_id = _clean_env(os.getenv("SHEET_ID"))

    if not self.sheet_id:
      raise ValueError("SHEET_ID must be set in .env")

    self.google_sheets = GoogleSheets(self.sheet_id)
    self.database_path = resolve_db_path()

  def read_from_google_sheets(self):
    """Read every worksheet tab as a table-like dataset."""
    return self.google_sheets.read_all_sheets()
  
  def write_to_sheet(self, allow_updates=True):
    """
    Export every SQLite table to its own worksheet tab, unless that would erase sheet-only data.

    With allow_updates=False, also refuse to change any row that is already in the sheet.
    """
    if not self.database_path.exists():
      raise FileNotFoundError(f"SQLite database not found: {self.database_path}")

    # Check every tab before writing any, so a refused export leaves the sheet untouched.
    self._check_no_sheet_data_loss(allow_updates)

    exported_tables = []

    for table_name in list_tables():
      columns, rows = read_table(table_name)

      values = [columns]
      values.extend([list(row) for row in rows])

      self.google_sheets.overwrite_sheet(table_name, values)

      exported_tables.append({
        'tableName': table_name,
        'sheetName': table_name,
        'rowsWritten': len(rows),
      })

    self.google_sheets.set_sync_meta('sheets_python_last_write_ts', self.google_sheets.get_last_modified_timestamp())

    return exported_tables

  def _check_no_sheet_data_loss(self, allow_updates):
    """Raise SheetDataLossError if a tab holds data that the export would erase."""
    table_names = set(list_tables())
    problems = []

    for sheet in self.google_sheets.read_all_sheets():
      name = sheet['sheetName']
      if name not in table_names:
        continue  # Exports never touch tabs without a matching table.

      loss = _describe_sheet_data_loss(sheet['columns'], sheet['rows'], *read_table(name), allow_updates)
      if loss:
        problems.append(f'{name}: {loss}')

    if problems:
      raise SheetDataLossError(
        'Export stopped, nothing was changed. It would erase data in the sheet ('
        + '; '.join(problems)
        + '). To keep the sheet, sync with sheets_to_db. To replace edited rows with the database, '
        'sync with db_to_sheets. To drop rows or columns, delete them from the sheet first.'
      )

  def write_to_database(self):
    """Import every Google Sheets tab into SQLite, replacing each table entirely."""
    if not self.database_path.exists():
      raise FileNotFoundError(f"SQLite database not found: {self.database_path}")

    imported_tables = []
    backup_path = self.database_path.with_suffix(f"{self.database_path.suffix}.bak")

    shutil.copy2(self.database_path, backup_path)

    try:
      for table in self.google_sheets.read_all_sheets():
        columns = table['columns']
        rows = table['rows']
        sheet_name = table['sheetName']

        if not columns:
          continue

        replace_table(sheet_name, columns, rows)

        imported_tables.append({
          'tableName': sheet_name,
          'sheetName': sheet_name,
          'rowsWritten': len(rows),
        })

      set_sync_meta('sqlite_python_last_write_ts', get_db_last_modified_timestamp())

      return imported_tables
    except Exception:
      # Restore the previous DB snapshot to avoid partial table replacement corruption.
      shutil.copy2(backup_path, self.database_path)
      raise
    finally:
      try:
        if backup_path.exists():
          backup_path.unlink()
      except OSError:
        pass

  def compare_versions(self):
    """
    Compare sheet/database versions using four timestamps and return a sync verdict.

    The four tracked timestamps are:
    - sheets_external_last_edit_ts
    - sqlite_external_last_edit_ts
    - sheets_python_last_write_ts
    - sqlite_python_last_write_ts
    """
    sheets_last_modified_ts = self.google_sheets.get_last_modified_timestamp()
    sqlite_last_modified_ts = get_db_last_modified_timestamp()

    sheets_python_last_write_ts = self.google_sheets.get_sync_meta('sheets_python_last_write_ts')
    sqlite_python_last_write_ts = get_sync_meta('sqlite_python_last_write_ts')

    sheets_last_modified = _parse_iso(sheets_last_modified_ts)
    sqlite_last_modified = _parse_iso(sqlite_last_modified_ts)
    sheets_python_last_write = _parse_iso(sheets_python_last_write_ts)
    sqlite_python_last_write = _parse_iso(sqlite_python_last_write_ts)

    sheets_edit_source = _classify_edit_source(sheets_last_modified, sheets_python_last_write)
    sqlite_edit_source = _classify_edit_source(sqlite_last_modified, sqlite_python_last_write)

    sheets_external_last_edit_ts = (
      sheets_last_modified_ts
      if _is_external_edit(sheets_last_modified, sheets_python_last_write)
      else None
    )
    sqlite_external_last_edit_ts = (
      sqlite_last_modified_ts
      if _is_external_edit(sqlite_last_modified, sqlite_python_last_write)
      else None
    )

    verdict = self._decide_sync_verdict(
      sheets_external_last_edit_ts,
      sqlite_external_last_edit_ts,
    )

    return {
      'sheets_last_modified_ts': sheets_last_modified_ts,
      'sqlite_last_modified_ts': sqlite_last_modified_ts,
      'sheets_external_last_edit_ts': sheets_external_last_edit_ts,
      'sqlite_external_last_edit_ts': sqlite_external_last_edit_ts,
      'sheets_python_last_write_ts': sheets_python_last_write_ts,
      'sqlite_python_last_write_ts': sqlite_python_last_write_ts,
      'sheets_edit_source': sheets_edit_source,
      'sqlite_edit_source': sqlite_edit_source,
      'verdict': verdict,
    }

  def _decide_sync_verdict(self, sheets_external_ts, sqlite_external_ts):
    """Decide which side should override the other based on external edit timestamps."""
    sheets_external = _parse_iso(sheets_external_ts)
    sqlite_external = _parse_iso(sqlite_external_ts)

    if sheets_external and not sqlite_external:
      return 'sheets_overrides_sqlite'

    if sqlite_external and not sheets_external:
      return 'sqlite_overrides_sheets'

    if sheets_external and sqlite_external:
      if sheets_external > sqlite_external:
        return 'sheets_overrides_sqlite'
      if sqlite_external > sheets_external:
        return 'sqlite_overrides_sheets'
      return 'conflict_same_external_timestamp'

    return 'already_in_sync_or_no_external_changes'

  def compare_and_sync(self):
    """Compare both sides and apply the verdict when a clear winner exists."""
    comparison = self.compare_versions()
    verdict = comparison['verdict']

    if verdict == 'sheets_overrides_sqlite':
      comparison['action'] = 'write_to_database'
      comparison['sync_result'] = self.write_to_database()
      return comparison

    if verdict == 'sqlite_overrides_sheets':
      comparison['action'] = 'write_to_sheet'
      # A fresh deployment's file time looks like a new edit, so never change existing sheet rows here.
      comparison['sync_result'] = self.write_to_sheet(allow_updates=False)
      return comparison

    comparison['action'] = 'none'
    comparison['sync_result'] = []
    return comparison

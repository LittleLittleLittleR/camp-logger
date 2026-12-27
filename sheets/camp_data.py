"""The camp's data, read from Google Sheets and kept in memory for a short time."""
import logging
import os
import threading
import time
from dataclasses import dataclass

from .google_sheets import GoogleSheets

# The bot reads only these tabs, so any other tab in the sheet stays private.
CAMP_TABS = ('events', 'items', 'allocations', 'locations', 'facilities', 'categories')
CACHE_SECONDS = 60
RETRY_SECONDS = 10
logger = logging.getLogger(__name__)


class SheetUnavailableError(RuntimeError):
  """Raised when the sheet cannot be loaded and there is no earlier copy to use."""


@dataclass
class CampData:
  """A copy of the camp tables, each stored as (columns, rows)."""
  tables: dict[str, tuple[list[str], list[list[str]]]]
  is_current: bool

  def records(self, table_name: str) -> list[dict[str, str]]:
    """Return a table's rows as dictionaries, skipping blank rows and unnamed or repeated columns."""
    columns, rows = self.tables.get(table_name, ([], []))
    names = [column.strip().lower().replace(' ', '_') for column in columns]
    records = []
    for row in rows:
      record = {}
      for name, value in zip(names, row):
        if name and name not in record:
          record[name] = value.strip()
      if any(record.values()):
        records.append(record)
    return records


# Kept in memory only. A restart clears it, and the next question loads the sheet again.
_cached: CampData | None = None
_next_load = 0.0
_load_lock = threading.Lock()


def load_camp_data() -> CampData:
  """
  Return the sheet's data, reloading it at most once every CACHE_SECONDS.

  If Google cannot be reached, return the last copy marked as not current, or raise
  SheetUnavailableError if there is none.
  """
  global _cached, _next_load
  # Messages are answered in threads, so let one load the sheet while the others wait for its result.
  with _load_lock:
    if time.monotonic() >= _next_load:
      _cached = _load_from_google(_cached)
      # After a failed first load, waiting messages share the failure instead of each trying again.
      _next_load = time.monotonic() + (CACHE_SECONDS if _cached else RETRY_SECONDS)
    if _cached is None:
      raise SheetUnavailableError('Could not load the Google Sheet. Please try again in a minute.')
    return _cached


def _load_from_google(last_copy: CampData | None) -> CampData | None:
  try:
    sheet_id = os.getenv('SHEET_ID', '').strip().strip('"\'')
    if not sheet_id:
      raise ValueError('SHEET_ID is not configured')
    return CampData(GoogleSheets(sheet_id).read_tabs(CAMP_TABS), is_current=True)
  except Exception:
    logger.exception('Could not load the Google Sheet')
    return CampData(last_copy.tables, is_current=False) if last_copy else None

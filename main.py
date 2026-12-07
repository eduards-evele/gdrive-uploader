from __future__ import print_function
import os
import json
import time
import sqlite3
from pathlib import Path
from datetime import datetime

from googleapiclient.discovery import build
from google.oauth2 import service_account

# --- Configuration ---
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

SPREADSHEET_ID = os.getenv('GOOGLE_SHEET_ID')
SQLITE_PATH = os.getenv('SQLITE_PATH')              # path to the .db / .sqlite file
TABLES = os.getenv('TABLES')                        # semicolon separated table names
SHEET_NAMES = os.getenv('SHEETS')                   # semicolon separated; defaults to TABLES
COLUMNS = os.getenv('COLUMNS')                      # JSON: {"table": ["col1", "col2"], ...}; unset = all columns
ALLOW_EMPTY = os.getenv('ALLOW_EMPTY', '0') == '1'  # allow an empty table to mark ALL rows deleted

# Lock handling
SQLITE_BUSY_TIMEOUT = float(os.getenv('SQLITE_BUSY_TIMEOUT', '30'))  # seconds to wait inside SQLite
LOCK_RETRIES = int(os.getenv('LOCK_RETRIES', '5'))                   # whole-snapshot attempts
LOCK_RETRY_DELAY = float(os.getenv('LOCK_RETRY_DELAY', '30'))        # base delay, multiplied by attempt
SQLITE_READONLY = os.getenv('SQLITE_READONLY', '1') == '1'           # set 0 if mode=ro fails in WAL mode

SERVICE_ACCOUNT_FILE = "credentials.json"

UPDATED_AT_HEADER = "updated at"
STATUS_HEADER = "status"
DELETED = "deleted"
SEPARATOR_PREFIX = "journal updated at"


# --- Helpers ---

def authenticate():
    creds = service_account.Credentials.from_service_account_file(
        SERVICE_ACCOUNT_FILE, scopes=SCOPES
    )
    return build("sheets", "v4", credentials=creds)


def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def col_letter(idx):
    """0-based column index -> A1 column letter (0 -> A, 26 -> AA)."""
    idx += 1
    s = ''
    while idx:
        idx, r = divmod(idx - 1, 26)
        s = chr(65 + r) + s
    return s


def quote_sheet(name):
    return "'" + name.replace("'", "''") + "'"


def quote_ident(name):
    return '"' + name.replace('"', '""') + '"'


def to_cell(v):
    """Value -> the string form Sheets returns when reading (used for comparison)."""
    if v is None:
        return ''
    if isinstance(v, bool):
        return 'TRUE' if v else 'FALSE'
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def to_write(v):
    """Value -> something the Sheets API accepts."""
    if v is None:
        return ''
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return v


def id_key(v):
    s = to_cell(v).strip()
    return s if s else None


def normalize_row(row, column_count):
    """Truncate to column_count (drops timestamp/status), then pad with ''."""
    row = list(row)[:column_count]
    return row + [''] * (column_count - len(row))


def rows_are_different(sheet_row, db_row, column_count):
    a = [to_cell(c) for c in normalize_row(sheet_row, column_count)]
    b = [to_cell(c) for c in normalize_row(db_row, column_count)]
    return a != b


def is_marked_deleted(row, column_count):
    idx = column_count + 1
    return len(row) > idx and to_cell(row[idx]).strip().lower() == DELETED


def was_ever_deleted(row, column_count):
    return any(to_cell(c).strip().lower() == DELETED for c in row[column_count:])


def tail_is_malformed(row, column_count):
    """Well-formed rows have at most column_count + 2 cells (data, updated at, status)."""
    return len(row) > column_count + 2


def build_tail(existing_row, column_count, timestamp, status):
    """[timestamp, status] + blanks to wipe junk cells beyond the expected tail."""
    junk = max(0, len(existing_row) - (column_count + 2))
    return [timestamp, status] + [''] * junk


def is_separator_row(row):
    return bool(row) and to_cell(row[0]).startswith(SEPARATOR_PREFIX)


# --- Column selection ---

def parse_columns_config(raw):
    """Parses COLUMNS ({"table": ["col", ...]}). Empty/unset -> {} (all columns everywhere)."""
    if not raw or not raw.strip():
        return {}
    try:
        cfg = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"COLUMNS is not valid JSON: {e}")
    if not isinstance(cfg, dict):
        raise ValueError('COLUMNS must be a JSON object like {"table": ["col1", "col2"]}')

    result = {}
    for table, cols in cfg.items():
        if not isinstance(cols, list) or not all(isinstance(c, str) for c in cols):
            raise ValueError(f"COLUMNS['{table}'] must be a list of column names")
        cols = [c.strip() for c in cols if c.strip()]
        if cols:  # an empty list means "all columns"
            result[table] = cols
    return result


# --- SQLite: snapshot ---

def is_lock_error(e):
    msg = str(e).lower()
    return 'locked' in msg or 'busy' in msg


def open_sqlite(path):
    if not path:
        raise ValueError("SQLITE_PATH is not set")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"SQLite file not found: {path}")

    uri = Path(path).resolve().as_uri()  # handles spaces and special characters
    if SQLITE_READONLY:
        uri += "?mode=ro"

    # isolation_level=None: we control BEGIN/COMMIT ourselves
    conn = sqlite3.connect(uri, uri=True, timeout=SQLITE_BUSY_TIMEOUT, isolation_level=None)
    conn.execute(f"PRAGMA busy_timeout = {int(SQLITE_BUSY_TIMEOUT * 1000)}")
    conn.execute("PRAGMA query_only = ON")  # extra safety when not opened with mode=ro
    return conn


def read_table(conn, table, selected=None):
    """
    Returns (header, rows, id_col_idx) with raw SQLite values.
    `selected` is an optional list of column names to read (None/empty = all columns).
    The id column (named 'id', else the table's first column) is always included,
    because it identifies rows in the sheet.
    """
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?",
        (table,)
    ).fetchone()
    if not exists:
        raise ValueError(f"Table '{table}' not found in SQLite database")

    probe = conn.execute(f"SELECT * FROM {quote_ident(table)} LIMIT 0")
    all_cols = [d[0] for d in probe.description]
    by_lower = {c.lower(): c for c in all_cols}  # SQLite column names are case-insensitive
    id_col = by_lower.get('id', all_cols[0])

    if selected:
        chosen, unknown = [], []
        for name in selected:
            actual = by_lower.get(name.lower())
            if actual is None:
                unknown.append(name)
            elif actual not in chosen:
                chosen.append(actual)
        if unknown:
            raise ValueError(
                f"Unknown column(s) {unknown} in table '{table}'. Available: {all_cols}"
            )
        if id_col not in chosen:
            print(f"⚠️ '{table}': id column '{id_col}' is required for syncing, adding it automatically.")
            chosen.insert(0, id_col)
    else:
        chosen = all_cols

    cols_sql = ", ".join(quote_ident(c) for c in chosen)
    cur = conn.execute(f"SELECT {cols_sql} FROM {quote_ident(table)}")
    rows = [list(r) for r in cur.fetchall()]
    return chosen, rows, chosen.index(id_col)


def read_snapshot_once(path, tables, columns_cfg):
    """
    Reads all tables inside ONE read transaction, so they reflect the same moment.
    Returns {table: (header, rows, id_col_idx) or Exception}.
    """
    conn = open_sqlite(path)
    try:
        conn.execute("BEGIN")  # deferred; the snapshot starts at the first read
        snapshot = {}
        try:
            for table in tables:
                try:
                    snapshot[table] = read_table(conn, table, columns_cfg.get(table))
                except ValueError as e:  # missing table / unknown column: report, keep the others
                    snapshot[table] = e
        finally:
            conn.execute("COMMIT")
        return snapshot
    finally:
        conn.close()


def read_snapshot(path, tables, columns_cfg):
    """Retries the whole snapshot if the database is locked."""
    for attempt in range(1, LOCK_RETRIES + 1):
        try:
            return read_snapshot_once(path, tables, columns_cfg)
        except sqlite3.OperationalError as e:
            if is_lock_error(e) and attempt < LOCK_RETRIES:
                delay = LOCK_RETRY_DELAY * attempt
                print(f"⏳ Database locked ({e}). Retry {attempt}/{LOCK_RETRIES - 1} in {delay:.0f}s...")
                time.sleep(delay)
                continue
            raise


# --- Main logic ---

def process_and_update(service, snapshot, tables, sheet_names):
    table_list = tables
    sheet_list = [s.strip() for s in (sheet_names or ';'.join(tables)).split(';') if s.strip()]

    if len(table_list) != len(sheet_list):
        raise ValueError(
            f"Table count ({len(table_list)}) does not match sheet count ({len(sheet_list)})"
        )

    for table, target_sheet_name in zip(table_list, sheet_list):
        print(f"\n--- Processing table '{table}' -> sheet '{target_sheet_name}' ---")
        sheet_ref = quote_sheet(target_sheet_name)

        # 1. Take the table from the snapshot
        data = snapshot[table]
        if isinstance(data, Exception):
            print(f"❌ Error reading SQLite table '{table}': {data}")
            continue
        header, db_rows, id_col_idx = data
        column_count = len(header)
        print(f"Columns ({column_count}): {', '.join(header)}")

        if not db_rows and not ALLOW_EMPTY:
            print("⚠️ Table is empty, skipping update (set ALLOW_EMPTY=1 to override).")
            continue

        source_rows = {}
        for row in db_rows:
            key = id_key(row[id_col_idx])
            if key is None:
                print(f"⚠️ Skipping row without id: {row}")
                continue
            source_rows[key] = [to_write(v) for v in row]

        # 2. Read existing sheet
        try:
            result = service.spreadsheets().values().get(
                spreadsheetId=SPREADSHEET_ID,
                range=sheet_ref
            ).execute()
            existing_values = result.get('values', [])
        except Exception as e:
            print(f"❌ Error reading Google Sheet: {e}")
            continue

        rows_to_append = []
        rows_to_update = []        # (sheet_row_index, new_row, existing_row)
        rows_to_mark_deleted = []  # (sheet_row_index, existing_row)
        header_fix = None

        # 3. Detect new, changed and deleted rows
        if not existing_values:
            print("Sheet is empty. Appending header and all data.")
            rows_to_append = [header + [UPDATED_AT_HEADER, STATUS_HEADER]] + list(source_rows.values())
        else:
            sheet_header = [to_cell(c) for c in normalize_row(existing_values[0], column_count)]
            if sheet_header != header:
                header_fix = header
                print("⚠️ Sheet header differs from the selected columns. If you changed "
                      "COLUMNS or the table schema, clear this sheet and re-run to rebuild it.")

            existing_rows_map = {}
            for idx, row in enumerate(existing_values[1:]):
                if not row or is_separator_row(row):
                    continue
                if len(row) <= id_col_idx:
                    continue
                key = id_key(row[id_col_idx])
                if key is None:
                    continue
                existing_rows_map[key] = (idx + 2, row)

            print(f"Found {len(existing_rows_map)} existing rows with valid IDs")

            for key, row in source_rows.items():
                if key in existing_rows_map:
                    sheet_row_index, existing_row = existing_rows_map[key]
                    if (rows_are_different(existing_row, row, column_count)
                            or was_ever_deleted(existing_row, column_count)
                            or tail_is_malformed(existing_row, column_count)):
                        rows_to_update.append((sheet_row_index, row, existing_row))
                else:
                    rows_to_append.append(row)

            for key, (sheet_row_index, existing_row) in existing_rows_map.items():
                if key in source_rows:
                    continue
                if (is_marked_deleted(existing_row, column_count)
                        and not tail_is_malformed(existing_row, column_count)):
                    continue
                rows_to_mark_deleted.append((sheet_row_index, existing_row))

        # 4. Fix header
        if header_fix:
            print("Updating header row...")
            try:
                service.spreadsheets().values().update(
                    spreadsheetId=SPREADSHEET_ID,
                    range=f"{sheet_ref}!A1",
                    valueInputOption="RAW",
                    body={"values": [header_fix]}
                ).execute()
            except Exception as e:
                print(f"❌ Error updating header: {e}")

        # 5. Update changed rows: sheet values are replaced with SQLite values
        if rows_to_update:
            print(f"Updating {len(rows_to_update)} changed rows...")
            timestamp = now_str()
            batch_data = []
            for row_index, new_row, existing_row in rows_to_update:
                full_row = normalize_row(new_row, column_count) + \
                    build_tail(existing_row, column_count, timestamp, '')
                batch_data.append({
                    'range': f"{sheet_ref}!A{row_index}",
                    'values': [full_row]
                })
            try:
                service.spreadsheets().values().batchUpdate(
                    spreadsheetId=SPREADSHEET_ID,
                    body={'data': batch_data, 'valueInputOption': 'RAW'}
                ).execute()
                print(f"✅ Updated {len(rows_to_update)} rows successfully.")
            except Exception as e:
                print(f"❌ Error updating rows: {e}")

        # 6. Mark deleted rows (write only the timestamp + status cells)
        if rows_to_mark_deleted:
            print(f"Marking {len(rows_to_mark_deleted)} rows as deleted...")
            timestamp = now_str()
            batch_data = []
            for row_index, existing_row in rows_to_mark_deleted:
                batch_data.append({
                    'range': f"{sheet_ref}!{col_letter(column_count)}{row_index}",
                    'values': [build_tail(existing_row, column_count, timestamp, DELETED)]
                })
            try:
                service.spreadsheets().values().batchUpdate(
                    spreadsheetId=SPREADSHEET_ID,
                    body={'data': batch_data, 'valueInputOption': 'RAW'}
                ).execute()
                print(f"✅ Marked {len(rows_to_mark_deleted)} rows as deleted.")
            except Exception as e:
                print(f"❌ Error marking deleted rows: {e}")

        # 7. Append new rows + timestamp separator
        if rows_to_append:
            data_count = len(rows_to_append) - (1 if not existing_values else 0)
            print(f"Appending {data_count} new rows...")

            separator_row = [f"{SEPARATOR_PREFIX} {now_str()}"] + [""] * (column_count - 1)
            rows_to_append.append(separator_row)
            try:
                service.spreadsheets().values().append(
                    spreadsheetId=SPREADSHEET_ID,
                    range=sheet_ref,
                    valueInputOption="RAW",
                    insertDataOption="INSERT_ROWS",
                    body={"values": rows_to_append}
                ).execute()
                print("✅ Data and timestamp appended successfully.")
            except Exception as e:
                print(f"❌ Error appending to Sheet: {e}")
        elif not rows_to_update and not rows_to_mark_deleted and not header_fix:
            print("No new, changed, or deleted data found.")


def main():
    if not SPREADSHEET_ID:
        raise ValueError("GOOGLE_SHEET_ID is not set")
    if not TABLES:
        raise ValueError("TABLES is not set")

    tables = [t.strip() for t in TABLES.split(';') if t.strip()]
    columns_cfg = parse_columns_config(COLUMNS)

    unused = [t for t in columns_cfg if t not in tables]
    if unused:
        print(f"⚠️ COLUMNS has entries for tables not listed in TABLES (ignored): {unused}")

    # Read everything from SQLite first (one consistent snapshot, lock released
    # before any Google Sheets call), then sync.
    snapshot = read_snapshot(SQLITE_PATH, tables, columns_cfg)
    print(f"📸 Snapshot taken: {', '.join(tables)}")

    service = authenticate()
    process_and_update(service, snapshot, tables, SHEET_NAMES)


if __name__ == '__main__':
    main()
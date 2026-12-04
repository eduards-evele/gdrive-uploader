from __future__ import print_function
import os
import json
from datetime import datetime

import requests
from googleapiclient.discovery import build
from google.oauth2 import service_account

# --- Configuration ---
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

SPREADSHEET_ID = os.getenv('GOOGLE_SHEET_ID', '1cvqd2KckyQbIqtE6LlQ0dNnrTZ8PD7mzI_Ig13dvyr8')
SHEET_NAMES = os.getenv('SHEETS', 'Sheet1')       # Semicolon separated (e.g., "Sheet1")
ENDPOINTS = os.getenv('ENDPOINT', 'http://127.0.0.1:8000/exportJournal?asJson=true')       # Semicolon separated URLs
LOCAL_BACKUP_DIR = os.getenv('LOCAL_BACKUP_DIR', '/home/eduards')  # Semicolon separated directories (must match endpoint count)
SERVICE_ACCOUNT_FILE = "credentials.json"

UPDATED_AT_HEADER = "updated at"
STATUS_HEADER = "status"
DELETED = "deleted"
REQUEST_TIMEOUT = 30


# --- Helpers ---

def authenticate():
    """Authenticates and returns the Sheets service."""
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
    """Quote a sheet name for A1 notation (needed for names with spaces etc.)."""
    return "'" + name.replace("'", "''") + "'"


def to_cell(v):
    """Convert a value to the string form Sheets returns when reading (for comparison)."""
    if v is None:
        return ''
    if isinstance(v, bool):
        return 'TRUE' if v else 'FALSE'
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def to_write(v):
    """Convert a value to something the Sheets API accepts (keeps numbers/bools as-is)."""
    if v is None:
        return ''
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return v


def normalize_row(row, column_count):
    """Truncate to column_count (drops timestamp/status cells), then pad with ''."""
    row = list(row)[:column_count]
    return row + [''] * (column_count - len(row))


def rows_are_different(row1, row2, column_count):
    """Type-safe comparison of the data columns of two rows."""
    a = [to_cell(c) for c in normalize_row(row1, column_count)]
    b = [to_cell(c) for c in normalize_row(row2, column_count)]
    return a != b


def merge_rows(existing_row, new_row, column_count):
    """
    Use non-empty values from new_row; keep existing values where new_row is empty.
    Only the data columns are returned (timestamp/status are not included).
    """
    norm_existing = normalize_row(existing_row, column_count)
    norm_new = normalize_row(new_row, column_count)
    return [n if to_cell(n) != '' else e for e, n in zip(norm_existing, norm_new)]


def is_marked_deleted(row, column_count):
    """True if the status cell (column_count + 1) says 'deleted'."""
    status_idx = column_count + 1
    return len(row) > status_idx and to_cell(row[status_idx]).strip().lower() == DELETED


def tail_is_malformed(row, column_count):
    """
    A well-formed row has at most column_count + 2 cells (data, updated at, status).
    Anything longer comes from the old bug (stacked timestamps / 'deleted' cells).
    """
    return len(row) > column_count + 2


def build_tail(existing_row, column_count, timestamp, status):
    """
    Cells to write from column index column_count onward: [timestamp, status],
    plus empty strings to wipe any junk cells left over from the old bug.
    """
    junk = max(0, len(existing_row) - (column_count + 2))
    return [timestamp, status] + [''] * junk


def download_rows(url):
    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


# --- Main logic ---

def process_and_update(service, endpoints, sheet_names):
    if not SPREADSHEET_ID:
        raise ValueError("GOOGLE_SHEET_ID is not set")
    if not endpoints:
        raise ValueError("ENDPOINT is not set")

    url_list = [u.strip() for u in endpoints.split(';') if u.strip()]
    sheet_list = [s.strip() for s in sheet_names.split(';') if s.strip()]

    if len(url_list) != len(sheet_list):
        raise ValueError(
            f"Endpoint count ({len(url_list)}) does not match sheet count ({len(sheet_list)})"
        )

    for url, target_sheet_name in zip(url_list, sheet_list):
        print(f"\n--- Processing {target_sheet_name} ---")
        sheet_ref = quote_sheet(target_sheet_name)

        # 1. Download content
        try:
            print(f"Downloading from: {url}")
            json_rows = download_rows(url)
        except Exception as e:
            print(f"❌ Error downloading {url}: {e}")
            continue

        if not json_rows:
            print("⚠️ Output is empty, skipping update.")
            continue

        # Keep column order stable: always build rows from the header keys
        header = list(json_rows[0].keys())
        column_count = len(header)
        new_data_rows = [[to_write(row.get(k)) for k in header] for row in json_rows]

        # 2. Fetch existing sheet data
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

        # 3. Detect new, changed and deleted rows
        if not existing_values:
            print("Sheet is empty. Appending header and all data.")
            rows_to_append = [header + [UPDATED_AT_HEADER, STATUS_HEADER]] + new_data_rows
        else:
            # Detect ID column index
            try:
                id_col_idx = [h.lower() for h in header].index('id')
            except ValueError:
                id_col_idx = 0

            # {id: (1-based sheet row number, row_data)}
            existing_rows_map = {}
            for idx, row in enumerate(existing_values[1:]):
                try:
                    if len(row) > id_col_idx:
                        row_id = int(row[id_col_idx])
                        existing_rows_map[row_id] = (idx + 2, row)  # +1 header, +1 for 1-based
                except (ValueError, IndexError):
                    continue  # separator rows, blank rows, etc.

            print(f"Found {len(existing_rows_map)} existing rows with valid IDs")

            # IDs present in the source
            source_ids = set()
            for row in new_data_rows:
                try:
                    source_ids.add(int(row[id_col_idx]))
                except (ValueError, TypeError, IndexError):
                    continue

            # New / changed / restored rows
            for row in new_data_rows:
                try:
                    row_id = int(row[id_col_idx])
                except (ValueError, TypeError, IndexError):
                    continue

                if row_id in existing_rows_map:
                    sheet_row_index, existing_row = existing_rows_map[row_id]
                    was_deleted = any(
                        to_cell(c).strip().lower() == DELETED
                        for c in existing_row[column_count:]
                    )
                    if (rows_are_different(existing_row, row, column_count)
                            or was_deleted
                            or tail_is_malformed(existing_row, column_count)):
                        rows_to_update.append((sheet_row_index, row, existing_row))
                else:
                    rows_to_append.append(row)

            # Rows missing from the source -> mark as deleted (once)
            for row_id, (sheet_row_index, existing_row) in existing_rows_map.items():
                if row_id in source_ids:
                    continue
                if (is_marked_deleted(existing_row, column_count)
                        and not tail_is_malformed(existing_row, column_count)):
                    continue  # already correctly marked
                rows_to_mark_deleted.append((sheet_row_index, existing_row))

        # 4. Update changed rows
        if rows_to_update:
            print(f"Updating {len(rows_to_update)} changed rows...")
            timestamp = now_str()
            batch_data = []
            for row_index, new_row_data, existing_row_data in rows_to_update:
                merged = merge_rows(existing_row_data, new_row_data, column_count)
                # data + updated at + empty status (active) + wipe any junk cells
                full_row = merged + build_tail(existing_row_data, column_count, timestamp, '')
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

        # 5. Mark deleted rows (write only the timestamp + status cells)
        if rows_to_mark_deleted:
            print(f"Marking {len(rows_to_mark_deleted)} rows as deleted...")
            timestamp = now_str()
            batch_data = []
            for row_index, existing_row_data in rows_to_mark_deleted:
                tail = build_tail(existing_row_data, column_count, timestamp, DELETED)
                batch_data.append({
                    'range': f"{sheet_ref}!{col_letter(column_count)}{row_index}",
                    'values': [tail]
                })

            try:
                service.spreadsheets().values().batchUpdate(
                    spreadsheetId=SPREADSHEET_ID,
                    body={'data': batch_data, 'valueInputOption': 'RAW'}
                ).execute()
                print(f"✅ Marked {len(rows_to_mark_deleted)} rows as deleted.")
            except Exception as e:
                print(f"❌ Error marking deleted rows: {e}")

        # 6. Append new rows + timestamp separator
        if rows_to_append:
            data_count = len(rows_to_append) - (1 if not existing_values else 0)
            print(f"Appending {data_count} new rows...")

            separator_row = [f"journal updated at {now_str()}"] + [""] * (column_count - 1)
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
        elif not rows_to_update and not rows_to_mark_deleted:
            print("No new, changed, or deleted data found.")


def main():
    service = authenticate()
    process_and_update(service, ENDPOINTS, SHEET_NAMES)


if __name__ == '__main__':
    main()
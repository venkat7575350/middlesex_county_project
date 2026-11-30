"""
=============================================================================
Middlesex County Lakehouse - Silver Layer Level 1 ETL Pipeline
=============================================================================
This pipeline extracts Bronze datasets from Oracle (DEAUG26_RAMANA.BRZ_*),
applies data quality validations, cleaning, and standardization using
Python and pandas (+ geopandas), and loads records into Oracle Silver tables.

Target Tables:
  1. SILVER_DEPARTMENTS
  2. SILVER_VENDORS            (ALL vendors are loaded - TEST VENDOR rows included)
  3. SILVER_GIS_PROPERTIES     (every bronze row is loaded; see rules below)
  4. SILVER_EMPLOYEE_CATEGORIES

GIS rules (SILVER_GIS_PROPERTIES)
  * Dates       : every known format parsed; impossible dates repaired (2025-02-30 -> 2025-02-28,
                  2024-13-01 -> 2024-01-13, 31/04/2024 -> 2024-04-30); 0000-00-00 / 9999-12-31 / TBD / future -> NULL
  * Lat / Long  : swapped values re-ordered, lost minus sign restored, text converted, 0 / out-of-county -> NULL
                  (stored values; classification below uses the repaired coordinates even when outside the county)
  * Municipality / County:
      1. municipality is standardised to the 25 legal Middlesex County names;
      2. latitude AND longitude present and inside Middlesex County
         -> municipality = bronze name (or geopandas point-in-polygon name if missing), COUNTY = 'Middlesex';
      3. latitude AND longitude present but outside Middlesex County
         -> municipality and COUNTY = the real municipality / county found by the geopandas spatial join
            against the NJ county-subdivision boundaries;
      4. latitude AND longitude present but no boundary contains the point
         -> COUNTY = 'Not Defined' (municipality kept if present, else 'Not Defined');
      5. latitude or longitude NULL
         -> COUNTY = 'Not Defined' (municipality kept if present in bronze, else 'Not Defined').
      The row is ALWAYS loaded into the silver table.
  * Repairs are NOT written to SILVER_ERROR_LOG. They are only counted and
    summarised in SILVER_PROCESS_LOG (steps DQ_REPAIR_SUMMARY and COUNTY_SUMMARY).

Control Tables: SILVER_AUDIT_LOG, SILVER_PROCESS_LOG, SILVER_ERROR_LOG
  (SILVER_ERROR_LOG only receives real rejects: duplicate department 7 and
   employee-category FK violations)
=============================================================================
"""
import os
import sys
import time
import json
import re
import html
import difflib
from datetime import datetime, date
import calendar
from datetime import timedelta
import oracledb
import pandas as pd

# =============================================================================
# ORACLE DATABASE CONFIGURATION
# =============================================================================
CONFIG = {
    "host": os.getenv("ORACLE_HOST", "ec2-3-111-0-185.ap-south-1.compute.amazonaws.com"),
    "port": int(os.getenv("ORACLE_PORT", "1521")),
    "service_name": os.getenv("ORACLE_SERVICE", "orcl"),
    "user": os.getenv("ORACLE_USER", "desep26_samiksha"),
    "password": os.getenv("ORACLE_PASSWORD", "desep26_samiksha"),
    "schema": os.getenv("ORACLE_SCHEMA", "DEAUG26_RAMANA"),
    "batch_size": 500,
    "tiger_url": "https://www2.census.gov/geo/tiger/TIGER{year}/COUSUB/tl_{year}_34_cousub.zip",
}

LEGAL_MUNICIPALITIES = [
    'Carteret', 'Cranbury', 'Dunellen', 'East Brunswick', 'Edison',
    'Helmetta', 'Highland Park', 'Jamesburg', 'Metuchen', 'Middlesex',
    'Milltown', 'Monroe', 'New Brunswick', 'North Brunswick', 'Old Bridge',
    'Perth Amboy', 'Piscataway', 'Plainsboro', 'Sayreville', 'South Amboy',
    'South Brunswick', 'South Plainfield', 'South River', 'Spotswood', 'Woodbridge'
]
TOWN_LOOKUP = {t.lower(): t for t in LEGAL_MUNICIPALITIES}

MIDDLESEX_COUNTY = "Middlesex"
NJ_COUNTY_FIPS = {
    "001": "Atlantic", "003": "Bergen", "005": "Burlington", "007": "Camden",
    "009": "Cape May", "011": "Cumberland", "013": "Essex", "015": "Gloucester",
    "017": "Hudson", "019": "Hunterdon", "021": "Mercer", "023": "Middlesex",
    "025": "Monmouth", "027": "Morris", "029": "Ocean", "031": "Passaic",
    "033": "Salem", "035": "Somerset", "037": "Sussex", "039": "Union", "041": "Warren",
}

# Behaviour switches (defaults keep the previous behaviour)
KEEP_OUTSIDE_COORDINATES = False            # True -> store lat/long even when the point is outside Middlesex County
FORCE_NOT_DEFINED_WHEN_COORD_NULL = False   # True -> municipality also becomes 'Not Defined' when lat or long is NULL,
                                            #         even if bronze had a municipality

VENDOR_CATEGORY_MAP = {
    'construction': 'Construction & Facilities',
    'construction & facilities': 'Construction & Facilities',
    'construction and facilities': 'Construction & Facilities',
    'fleet': 'Fleet & Vehicle Maintenance',
    'fleet & vehicle maintenance': 'Fleet & Vehicle Maintenance',
    'fleet and vehicle maintenance': 'Fleet & Vehicle Maintenance',
    'legal': 'Legal & Consulting',
    'legal & consulting': 'Legal & Consulting',
    'legal and consulting': 'Legal & Consulting',
    'office': 'Office Supplies & Paper',
    'office supplies & paper': 'Office Supplies & Paper',
    'office supplies and paper': 'Office Supplies & Paper',
    'food': 'Food Services & Catering',
    'food services & catering': 'Food Services & Catering',
    'food services and catering': 'Food Services & Catering',
    'public': 'Public Safety & Uniforms',
    'public safety & uniforms': 'Public Safety & Uniforms',
    'public safety and uniforms': 'Public Safety & Uniforms',
    'educational': 'Educational Curriculum',
    'educational curriculum': 'Educational Curriculum',
    'medical': 'Medical & Laboratory Supplies',
    'medical & laboratory supplies': 'Medical & Laboratory Supplies',
    'medical and laboratory supplies': 'Medical & Laboratory Supplies',
    'it': 'IT & Technology Services',
    'it & technology services': 'IT & Technology Services',
    'it and technology services': 'IT & Technology Services',
}


def get_connection():
    """Establish and return connection to Oracle Database."""
    conn = oracledb.connect(
        user=CONFIG["user"],
        password=CONFIG["password"],
        host=CONFIG["host"],
        port=CONFIG["port"],
        service_name=CONFIG["service_name"]
    )
    cursor = conn.cursor()
    cursor.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {CONFIG['schema']}")
    cursor.close()
    return conn


def clear_silver_tables(conn):
    """Truncate/Delete existing Silver L1 and control records in child-to-parent order."""
    cursor = conn.cursor()
    tables_to_clear = [
        "SILVER_EMPLOYEE_CATEGORIES",
        "SILVER_GIS_PROPERTIES",
        "SILVER_VENDORS",
        "SILVER_DEPARTMENTS",
        "SILVER_PROCESS_LOG",
        "SILVER_ERROR_LOG",
        "SILVER_AUDIT_LOG",
    ]
    print("\n--- Clearing existing Level 1 records in child-to-parent order ---")
    for tbl in tables_to_clear:
        try:
            cursor.execute(f"DELETE FROM {CONFIG['schema']}.{tbl}")
            print(f"  Cleared {tbl}")
        except Exception as e:
            print(f"  Warning clearing {tbl}: {e}")
    conn.commit()
    cursor.close()
    print("Clean-slate initialization committed.")


def insert_audit_record(cursor, run_id, level, order, src_table, tgt_table,
                        start_time, end_time, duration_sec, rows_read,
                        rows_inserted, rows_dups, rows_rejected,
                        status='SUCCESS', err_summary=None):
    """Insert completed audit record and return generated AUDIT_LOG_ID."""
    id_var = cursor.var(oracledb.NUMBER)
    cursor.execute(f"""
        INSERT INTO {CONFIG['schema']}.SILVER_AUDIT_LOG (
            PIPELINE_RUN_ID, LOAD_LEVEL, LOAD_ORDER, SOURCE_TABLE_NAME, TARGET_TABLE_NAME,
            LOAD_STATUS, LOAD_START_TIME, LOAD_END_TIME, DURATION_SECONDS,
            ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DUPLICATE_REMOVED, ROWS_REJECTED,
            IS_FULL_LOAD, LOADED_BY, ERROR_SUMMARY
        ) VALUES (
            :1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13, :14, :15, :16, :17
        ) RETURNING AUDIT_LOG_ID INTO :18
    """, [
        run_id, level, order, src_table, tgt_table,
        status, start_time, end_time, duration_sec,
        rows_read, rows_inserted, 0, rows_dups, rows_rejected,
        'Y', CONFIG['user'], err_summary, id_var
    ])
    return int(id_var.getvalue()[0])


def insert_process_log(cursor, audit_id, run_id, timestamp, tgt_table, step_name, message, rows_affected=0, elapsed_ms=0, level='INFO'):
    """Insert process milestone log into SILVER_PROCESS_LOG."""
    cursor.execute(f"""
        INSERT INTO {CONFIG['schema']}.SILVER_PROCESS_LOG (
            AUDIT_LOG_ID, PIPELINE_RUN_ID, LOG_TIMESTAMP, LOG_LEVEL,
            TARGET_TABLE_NAME, STEP_NAME, MESSAGE, ROWS_AFFECTED, ELAPSED_MS
        ) VALUES (
            :1, :2, :3, :4, :5, :6, :7, :8, :9
        )
    """, [audit_id, run_id, timestamp, level, tgt_table, step_name, message, rows_affected, elapsed_ms])


def insert_error_logs(cursor, error_records, audit_id):
    """Batch insert real rejects / duplicates into SILVER_ERROR_LOG."""
    if not error_records:
        return
    sql = f"""
        INSERT INTO {CONFIG['schema']}.SILVER_ERROR_LOG (
            AUDIT_LOG_ID, PIPELINE_RUN_ID, ERROR_TIMESTAMP, SOURCE_TABLE_NAME,
            TARGET_TABLE_NAME, SOURCE_RECORD_KEY, COLUMN_NAME, ERROR_TYPE,
            ERROR_CODE, ERROR_MESSAGE, RAW_VALUE, RAW_RECORD, ROW_VALUES,
            ERROR_SEVERITY, IS_RESOLVED, RESOLVED_DATE, RESOLVED_BY
        ) VALUES (
            :1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13, :14, :15, :16, :17
        )
    """
    batch_size = 500
    for i in range(0, len(error_records), batch_size):
        batch = []
        for rec in error_records[i:i + batch_size]:
            rec[0] = audit_id
            batch.append(rec)
        cursor.executemany(sql, batch)


# =============================================================================
# TABLE 1: SILVER_DEPARTMENTS
# =============================================================================
def load_silver_departments(conn, run_id, batch_id):
    start_time = time.time()
    start_dt = datetime.now()
    cursor = conn.cursor()
    src_table = "BRZ_DEPARTMENT"
    tgt_table = "SILVER_DEPARTMENTS"
    print(f"\n[1/4] Processing {src_table} -> {tgt_table}...")

    df = pd.read_sql(f"SELECT * FROM {CONFIG['schema']}.{src_table}", conn)
    rows_read = len(df)

    official_titles = {
        1: "County Administration",
        2: "Department of Business Development & Education",
        3: "Department of Finance",
        4: "Department of Public Safety & Health",
        5: "Department of Infrastructure Management",
        6: "Department of Community Services"
    }

    clean_records = []
    error_records = []
    rows_dups = 0

    for idx, row in df.iterrows():
        dept_id = int(row['DEPT_ID'])
        row_dict = {k: (None if pd.isna(v) else str(v)) for k, v in row.to_dict().items()}
        json_row = json.dumps(row_dict)

        if dept_id == 7:
            rows_dups += 1
            error_records.append([
                None, run_id, datetime.now(), src_table, tgt_table,
                '7', 'DEPT_ID', 'DUPLICATE_KEY', 'DQ_DEPT_DUP_007',
                'Duplicate Department ID 7 (DEPT_PSH) remapped to official Department ID 4',
                str(row['DEPT_ID']), json_row, json_row,
                'WARNING', 'Y', date.today(), 'ETL_PIPELINE'
            ])
            continue

        clean_code = str(row['DEPT_CODE']).strip().upper()
        clean_name = official_titles.get(dept_id, str(row['DEPT_NAME']).strip())

        clean_records.append([
            dept_id, clean_code, clean_name, batch_id, src_table, date.today(), None
        ])

    insert_sql = f"""
        INSERT INTO {CONFIG['schema']}.{tgt_table} (
            DEPT_ID, DEPT_CODE, DEPT_NAME, SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE
        ) VALUES (:1, :2, :3, :4, :5, :6, :7)
    """
    cursor.executemany(insert_sql, clean_records)

    end_time = time.time()
    end_dt = datetime.now()
    duration_sec = round(end_time - start_time, 3)
    elapsed_ms = int(duration_sec * 1000)

    audit_id = insert_audit_record(
        cursor, run_id, 1, 1, src_table, tgt_table,
        start_dt, end_dt, duration_sec, rows_read,
        len(clean_records), rows_dups, 0
    )

    insert_process_log(cursor, audit_id, run_id, start_dt, tgt_table, 'INGEST_START', f'Ingesting raw records from {src_table}', rows_read, 0)
    insert_process_log(cursor, audit_id, run_id, end_dt, tgt_table, 'LOAD_COMPLETE', f'Successfully loaded {len(clean_records)} records into {tgt_table}', len(clean_records), elapsed_ms)

    insert_error_logs(cursor, error_records, audit_id)

    conn.commit()
    cursor.close()
    print(f"  Loaded {len(clean_records)} clean rows into {tgt_table} (1 duplicate remapped, elapsed: {duration_sec}s)")


# =============================================================================
# TABLE 2: SILVER_VENDORS
# =============================================================================
def load_silver_vendors(conn, run_id, batch_id):
    start_time = time.time()
    start_dt = datetime.now()
    cursor = conn.cursor()
    src_table = "BRZ_VENDOR"
    tgt_table = "SILVER_VENDORS"
    print(f"\n[2/4] Processing {src_table} -> {tgt_table}...")

    df = pd.read_sql(f"SELECT * FROM {CONFIG['schema']}.{src_table}", conn)
    rows_read = len(df)

    clean_records = []
    rows_rejected = 0

    for idx, row in df.iterrows():
        raw_name = str(row['VENDOR_NAME']) if not pd.isna(row['VENDOR_NAME']) else ""

        # NOTE: rows named 'TEST VENDOR' are valid records and are loaded into SILVER_VENDORS like any other vendor.

        vendor_id = int(row['VENDOR_ID'])

        # 1. Unescape HTML and strip trailing comma/whitespace
        clean_name = html.unescape(raw_name).strip().rstrip(',').strip()

        # 2. Standardize vendor_code to VEND-XXXXX (5 digits)
        raw_code = str(row['VENDOR_CODE']) if not pd.isna(row['VENDOR_CODE']) else ""
        m = re.search(r'(\d+)', raw_code)
        if m:
            clean_code = f"VEND-{int(m.group(1)):05d}"
        else:
            clean_code = raw_code.strip().upper()

        # 3. Standardize PRIMARY_ITEM_CATEGORY using mapping
        raw_cat = str(row['PRIMARY_ITEM_CATEGORY']).strip() if not pd.isna(row['PRIMARY_ITEM_CATEGORY']) else None
        if raw_cat:
            clean_cat = VENDOR_CATEGORY_MAP.get(raw_cat.lower(), raw_cat)
        else:
            clean_cat = None

        clean_records.append([
            vendor_id, clean_code, clean_name, clean_cat, batch_id, src_table, date.today(), None
        ])

    insert_sql = f"""
        INSERT INTO {CONFIG['schema']}.{tgt_table} (
            VENDOR_ID, VENDOR_CODE, VENDOR_NAME, PRIMARY_ITEM_CATEGORY,
            SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE
        ) VALUES (:1, :2, :3, :4, :5, :6, :7, :8)
    """
    batch_size = CONFIG["batch_size"]
    for i in range(0, len(clean_records), batch_size):
        cursor.executemany(insert_sql, clean_records[i:i + batch_size])

    end_time = time.time()
    end_dt = datetime.now()
    duration_sec = round(end_time - start_time, 3)
    elapsed_ms = int(duration_sec * 1000)

    audit_id = insert_audit_record(
        cursor, run_id, 1, 2, src_table, tgt_table,
        start_dt, end_dt, duration_sec, rows_read,
        len(clean_records), 0, rows_rejected
    )

    insert_process_log(cursor, audit_id, run_id, start_dt, tgt_table, 'INGEST_START', f'Ingesting raw records from {src_table}', rows_read, 0)
    insert_process_log(cursor, audit_id, run_id, end_dt, tgt_table, 'LOAD_COMPLETE', f'Successfully loaded {len(clean_records)} records into {tgt_table}', len(clean_records), elapsed_ms)

    conn.commit()
    cursor.close()
    print(f"  Loaded {len(clean_records)} clean rows into {tgt_table} (all vendors loaded incl. TEST VENDOR rows, elapsed: {duration_sec}s)")


# =============================================================================
# TABLE 3: SILVER_GIS_PROPERTIES
# =============================================================================
def clean_municipality(raw):
    """Standardize municipality variations to 25 legal towns of Middlesex County."""
    if not raw or pd.isna(raw):
        return None
    s = str(raw).strip()
    clean = re.sub(r'(?i)\b(Township|Twp\.?|Borough|Boro\.?|City|Town)\b', '', s).strip()
    clean_low = clean.lower()

    if clean_low in TOWN_LOOKUP:
        return TOWN_LOOKUP[clean_low]

    matches = difflib.get_close_matches(clean, LEGAL_MUNICIPALITIES, n=1, cutoff=0.4)
    if matches:
        return matches[0]
    matches = difflib.get_close_matches(clean_low, list(TOWN_LOOKUP.keys()), n=1, cutoff=0.4)
    if matches:
        return TOWN_LOOKUP[matches[0]]
    return clean


# =============================================================================
# DATE PARSING / REPAIR
# =============================================================================
NOT_DEFINED = "Not Defined"
_DATE_NULL_TOKENS = {"", "NAN", "NONE", "NAT", "NULL", "N/A", "NA", "TBD", "TBA", "UNKNOWN", "-", "--", "?"}
_DATE_TEXT_FORMATS = [
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d %H:%M:%S.%f",
    "%d-%b-%Y", "%d-%B-%Y", "%d %b %Y", "%d %B %Y", "%b %d %Y", "%b %d, %Y", "%B %d, %Y", "%B %d %Y",
    "%d-%b-%y", "%b %d, %y", "%Y%m%d",
]
MIN_VALID_DATE = date(1900, 1, 2)


def _safe_date(y, m, d):
    """Build a date; when the day overflows the month (Feb 30, Apr 31) clamp to the last day of that month."""
    if not (1 <= m <= 12) or y < 1 or y > 9999 or d < 1:
        return None, False
    last = calendar.monthrange(y, m)[1]
    if d > last:
        return date(y, m, last), True
    return date(y, m, d), False


def parse_and_repair_date(raw_date, allow_future=False):
    """
    Standardise and repair one date value.
    Returns (date_or_None, repair_code_or_None, message_or_None).
      DQ_DATE_REPAIRED  : value was fixable (day overflow, swapped day/month, 2-digit year ...)
      DQ_DATE_SENTINEL  : placeholder (0000-00-00, 00/00/0000, 1900-01-01, 9999-12-31, N/A, TBD) -> NULL
      DQ_DATE_FUTURE    : date later than today (impossible survey / event date) -> NULL
    Ambiguous nn/nn/yyyy is read as MM/DD/YYYY (US style) unless the first number is > 12.
    """
    if raw_date is None or (isinstance(raw_date, float) and pd.isna(raw_date)) or raw_date is pd.NaT:
        return None, None, None
    if isinstance(raw_date, (datetime, pd.Timestamp)):
        s = pd.Timestamp(raw_date).strftime("%Y-%m-%d")
    elif isinstance(raw_date, date):
        s = raw_date.strftime("%Y-%m-%d")
    else:
        s = str(raw_date).strip()
    if s.upper() in _DATE_NULL_TOKENS:
        if s.upper() in ("", "NAN", "NONE", "NAT", "NULL"):
            return None, None, None
        return None, "DQ_DATE_SENTINEL", f"Missing/sentinel placeholder date '{s}' converted to NULL"
    if re.fullmatch(r"[0\-/\.: ]+", s):                                   # 0000-00-00, 00/00/0000
        return None, "DQ_DATE_SENTINEL", f"Missing/sentinel placeholder date '{s}' converted to NULL"

    result, repaired, note = None, False, None
    m = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[T\s].*)?$", s)           # YYYY-MM-DD (also ISO with time)
    m2 = re.match(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{4}|\d{2})(?:\s.*)?$", s)         # MM/DD/YYYY | DD/MM/YYYY | MM-DD-YY
    if m:
        y, a, b = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if a > 12 and b <= 12:                                                         # 2024-13-01 -> 2024-01-13
            a, b, repaired, note = b, a, True, f"Swapped day/month in '{s}'"
        result, clamped = _safe_date(y, a, b)
        if clamped:
            repaired, note = True, f"Day overflow in '{s}' clamped to end of month"
    elif m2:
        a, b, yy = int(m2.group(1)), int(m2.group(2)), m2.group(3)
        y = int(yy) if len(yy) == 4 else (2000 + int(yy) if int(yy) <= 69 else 1900 + int(yy))
        mo, d = (b, a) if a > 12 else (a, b)                                          # DD/MM/YYYY only when first > 12
        result, clamped = _safe_date(y, mo, d)
        if clamped:
            repaired, note = True, f"Day overflow in '{s}' clamped to end of month"
        if len(yy) == 2:
            repaired, note = True, note or f"Two-digit year in '{s}' expanded"
    elif re.fullmatch(r"\d{9,10}(\.\d+)?", s):                                       # epoch seconds
        result = (datetime(1970, 1, 1) + timedelta(seconds=float(s))).date()
    else:
        for fmt in _DATE_TEXT_FORMATS:
            try:
                result = datetime.strptime(s, fmt).date()
                break
            except ValueError:
                continue
        if result is None:                                                             # 'July 17, 2040', '12 Jan 2024' variants
            try:
                result = pd.to_datetime(s, errors="raise").date()
            except Exception:
                result = None

    if result is None:
        return None, "DQ_DATE_SENTINEL", f"Unparseable date '{s}' converted to NULL"
    if result < MIN_VALID_DATE or result.year >= 2100:
        return None, "DQ_DATE_SENTINEL", f"Placeholder date '{s}' converted to NULL"
    if not allow_future and result > date.today():
        return None, "DQ_DATE_FUTURE", f"Date '{s}' is in the future - converted to NULL"
    if repaired:
        return result, "DQ_DATE_REPAIRED", f"{note}; repaired to {result.isoformat()}"
    return result, None, None

# =============================================================================
# COORDINATES + MUNICIPALITY / COUNTY (geopandas)
# =============================================================================
LAT_RANGE = (40.2, 40.7)       # Middlesex County, NJ bounding box (with margin)
LON_RANGE = (-74.7, -74.1)


def _to_float(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    try:
        s = str(v).strip().replace(",", "")
        if s.upper() in ("", "NAN", "NONE", "NULL", "N/A", "NA", "-"):
            return None
        return float(s)
    except (ValueError, TypeError):
        return None


def repair_coordinates(raw_lat, raw_lon, check_bounds=True):
    """
    Returns (lat, lon, repair_code_or_None).
      DQ_GEO_SWAPPED  latitude / longitude were swapped            -> re-ordered
      DQ_GEO_SIGN     longitude lost its minus sign                -> restored
      DQ_GEO_ZERO     0 coordinate (failed geocode)                -> NULL pair
      DQ_GEO_BOUNDS   outside Middlesex County bounding box        -> NULL pair
    check_bounds=False skips the Middlesex bounding box (only a world sanity range is applied) so the
    repaired coordinates can still be used to find the real municipality / county of out-of-county points.
    """
    lat, lon = _to_float(raw_lat), _to_float(raw_lon)
    code = None
    if lat is not None and lon is not None:
        if (abs(lat) > 60 and abs(lon) < 60 and lon != 0) or (lat < 0 and lon > 0):
            lat, lon, code = lon, lat, "DQ_GEO_SWAPPED"
        if lon > 0:
            lon = -lon
            code = code or "DQ_GEO_SIGN"
        if lat == 0 or lon == 0:
            return None, None, "DQ_GEO_ZERO"
        if check_bounds:
            if not (LAT_RANGE[0] <= lat <= LAT_RANGE[1] and LON_RANGE[0] <= lon <= LON_RANGE[1]):
                return None, None, "DQ_GEO_BOUNDS"
        elif not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return None, None, "DQ_GEO_BOUNDS"
        return round(lat, 6), round(lon, 6), code
    # only one coordinate present: keep it only if plausible; the municipality rule then treats the row as unlocatable
    if lat is not None and not (LAT_RANGE[0] <= lat <= LAT_RANGE[1]):
        lat = None
    if lon is not None:
        lon = -abs(lon)
        if not (LON_RANGE[0] <= lon <= LON_RANGE[1]):
            lon = None
    return (round(lat, 6) if lat is not None else None), (round(lon, 6) if lon is not None else None), None


_BOUNDARY_CACHE = {}


def load_municipal_boundaries():
    """
    New Jersey municipal polygons as a GeoDataFrame with columns MUNICIPALITY, COUNTY, geometry.
      * Middlesex County polygons carry the 25 legal Middlesex municipality names and COUNTY = 'Middlesex'.
      * All other NJ counties carry their own municipality / county names (used for out-of-county points).
    Source order:
      1. env MUNICIPAL_BOUNDARY_FILE  (any file geopandas can read: .shp / .geojson / .gpkg / .zip)
         - without a COUNTYFP / COUNTY column every polygon is treated as Middlesex County
      2. U.S. Census TIGER/Line county subdivisions for New Jersey
    Returns None when boundaries cannot be loaded (the pipeline then skips the spatial fill).
    """
    if "gdf" in _BOUNDARY_CACHE:
        return _BOUNDARY_CACHE["gdf"]
    gdf = None
    try:
        import geopandas as gpd
        path = os.getenv("MUNICIPAL_BOUNDARY_FILE")
        sources = [path] if path else [CONFIG["tiger_url"].format(year=y) for y in (2024, 2023, 2022)]
        for src in sources:
            try:
                raw = gpd.read_file(src)
                cols = {c.upper(): c for c in raw.columns}
                name_col = cols.get("NAME") or cols.get("MUNICIPALITY") or cols.get("MUN") or cols.get("NAMELSAD")

                if "COUNTYFP" in cols:                                   # TIGER file: FIPS -> county name
                    county = raw[cols["COUNTYFP"]].astype(str).str.zfill(3).map(NJ_COUNTY_FIPS)
                elif "COUNTY" in cols:
                    county = (raw[cols["COUNTY"]].astype(str)
                              .str.replace(r"(?i)\s*county\s*$", "", regex=True).str.strip().str.title())
                else:
                    county = pd.Series(MIDDLESEX_COUNTY, index=raw.index)

                def _muni_name(n, c):
                    n = str(n)
                    if c == MIDDLESEX_COUNTY:                            # legal Middlesex names only
                        stripped = re.sub(r"(?i)\b(township|twp\.?|borough|boro\.?|city|town)\b", "", n).strip()
                        return TOWN_LOOKUP.get(stripped.lower())
                    if name_col.upper() == "NAMELSAD":                   # legal descriptor included -> strip trailing one
                        return re.sub(r"(?i)\s+(township|borough|city|town|village)$", "", n).strip()
                    return n.strip()                                     # TIGER NAME already has no descriptor

                muni = [_muni_name(n, c) for n, c in zip(raw[name_col], county)]
                raw = raw.assign(MUNICIPALITY=muni, COUNTY=county.values)
                raw = raw[raw["MUNICIPALITY"].notna() & raw["COUNTY"].notna()]
                raw = raw[raw["MUNICIPALITY"].astype(str).str.strip() != ""]
                raw = raw[~raw["MUNICIPALITY"].astype(str).str.lower().str.startswith("county subdivisions not defined")]
                if int((raw["COUNTY"] == MIDDLESEX_COUNTY).sum()) >= 20:
                    gdf = raw[["MUNICIPALITY", "COUNTY", "geometry"]].to_crs(4326)
                    print(f"  [GEO] Loaded {len(gdf)} municipal boundary polygons "
                          f"({gdf['COUNTY'].nunique()} counties) from {src}")
                    break
            except Exception as ex:
                print(f"  [GEO] Could not read boundaries from {src}: {ex}")
    except ImportError:
        print("  [GEO] geopandas is not installed (pip install geopandas pyogrio shapely) - spatial fill skipped")
    _BOUNDARY_CACHE["gdf"] = gdf
    return gdf


def locate_from_coordinates(lat_series, lon_series, boundaries, snap_metres=1000):
    """
    Point-in-polygon spatial join.  Points that fall just outside every polygon (rivers, bays, rounding)
    are snapped to the nearest municipality when it is within `snap_metres`.
    Returns a DataFrame (index = input index) with columns MUNICIPALITY and COUNTY, None when no polygon matches.
    """
    import geopandas as gpd
    n = len(lat_series)
    out = pd.DataFrame({"MUNICIPALITY": [None] * n, "COUNTY": [None] * n}, index=lat_series.index, dtype=object)
    if boundaries is None or n == 0:
        return out
    bnd = boundaries[["MUNICIPALITY", "COUNTY", "geometry"]]
    pts = gpd.GeoDataFrame({"_i": lat_series.index}, geometry=gpd.points_from_xy(lon_series.values, lat_series.values), crs=4326)

    hit = gpd.sjoin(pts, bnd, how="left", predicate="within").drop_duplicates("_i")
    out.loc[hit["_i"].values, ["MUNICIPALITY", "COUNTY"]] = hit[["MUNICIPALITY", "COUNTY"]].values

    miss = out["MUNICIPALITY"].isna()
    if miss.any():
        near = gpd.sjoin_nearest(pts[miss.values].to_crs(32618), bnd.to_crs(32618), how="left",
                                 max_distance=snap_metres).drop_duplicates("_i")
        out.loc[near["_i"].values, ["MUNICIPALITY", "COUNTY"]] = near[["MUNICIPALITY", "COUNTY"]].values
    return out.where(out.notna(), None)


def build_gis_records(df, run_id, batch_id, boundaries):
    """Pure transformation (no DB access): bronze DataFrame -> (clean_records, error_records, stats).
    Every row is loaded. Repairs are only counted, never written to SILVER_ERROR_LOG.
    Record layout: 0 id, 1 code, 2 municipality, 3 county, 4 lat, 5 lon, 6 zoning, 7 lot, 8 assessed,
                   9 flood, 10 land use, 11 survey date, 12 batch, 13 source, 14 load date, 15 updated date."""
    src_table, tgt_table = "BRZ_GIS_COUNTY_PROPERTIES", "SILVER_GIS_PROPERTIES"
    clean_records, error_records = [], []          # error_records stays empty for GIS
    stats = {"geo_filled": 0, "not_defined": 0, "geo_unavailable": 0,
             "geo_repaired": 0, "geo_nulled": 0, "date_repaired": 0, "date_nulled": 0,
             "in_county": 0, "outside_county": 0, "outside_unmatched": 0, "no_coords": 0}
    wide_lat, wide_lon = [], []                    # repaired coordinates used ONLY to find municipality / county

    for idx, row in df.iterrows():
        prop_id = int(row["PROPERTY_ID"])
        clean_code = f"PARCEL-{prop_id:06d}"
        clean_muni = clean_municipality(row["MUNICIPALITY"])

        # ---- coordinates: repair silently, just count
        lat_val, lon_val, geo_code = repair_coordinates(row["LATITUDE"], row["LONGITUDE"])
        if geo_code in ("DQ_GEO_SWAPPED", "DQ_GEO_SIGN"):
            stats["geo_repaired"] += 1
        elif geo_code in ("DQ_GEO_ZERO", "DQ_GEO_BOUNDS"):
            stats["geo_nulled"] += 1

        # same repair without the Middlesex bounding box -> used to locate out-of-county points
        lat_w, lon_w, _ = repair_coordinates(row["LATITUDE"], row["LONGITUDE"], check_bounds=False)
        wide_lat.append(lat_w)
        wide_lon.append(lon_w)
        if KEEP_OUTSIDE_COORDINATES and lat_w is not None and lon_w is not None:
            lat_val, lon_val = lat_w, lon_w

        # ---- survey date: repair silently, just count
        clean_date_val, repair_code, _ = parse_and_repair_date(row["LAST_SURVEY_DATE"])
        if repair_code == "DQ_DATE_REPAIRED":
            stats["date_repaired"] += 1
        elif repair_code:
            stats["date_nulled"] += 1

        # ---- numeric cleaning
        raw_val_str = str(row["ASSESSED_VALUE"]).strip() if not pd.isna(row["ASSESSED_VALUE"]) else None
        assessed_value = None
        if raw_val_str:
            try:
                assessed_value = round(float(re.sub(r"[\$,USD\s]", "", raw_val_str)), 2)
            except (ValueError, TypeError):
                assessed_value = None
        raw_lot_str = str(row["LOT_SIZE_SQFT"]).strip() if not pd.isna(row["LOT_SIZE_SQFT"]) else None
        lot_size = None
        if raw_lot_str:
            try:
                val = float(raw_lot_str)
                lot_size = None if (val <= 0 or val >= 99999999) else round(val, 2)
            except (ValueError, TypeError):
                lot_size = None

        zoning_code = str(row["ZONING_CODE"]).strip() if not pd.isna(row["ZONING_CODE"]) else None
        flood_zone = str(row["FLOOD_ZONE"]).strip() if not pd.isna(row["FLOOD_ZONE"]) else None
        land_use_type = str(row["LAND_USE_TYPE"]).strip() if not pd.isna(row["LAND_USE_TYPE"]) else None

        # county (index 3) is decided below once all points have been located
        clean_records.append([prop_id, clean_code, clean_muni, None, lat_val, lon_val, zoning_code, lot_size,
                              assessed_value, flood_zone, land_use_type, clean_date_val,
                              batch_id, src_table, date.today(), None])

    # ---- municipality + county: geopandas spatial join for every row with BOTH coordinates
    cdf = pd.DataFrame({"wlat": wide_lat, "wlon": wide_lon})
    has_xy = cdf["wlat"].notna() & cdf["wlon"].notna()

    found = pd.DataFrame({"MUNICIPALITY": [None] * len(cdf), "COUNTY": [None] * len(cdf)},
                         index=cdf.index, dtype=object)
    if has_xy.any() and boundaries is not None:
        res = locate_from_coordinates(cdf.loc[has_xy, "wlat"].astype(float),
                                      cdf.loc[has_xy, "wlon"].astype(float), boundaries)
        found.loc[res.index, ["MUNICIPALITY", "COUNTY"]] = res[["MUNICIPALITY", "COUNTY"]].values
    elif has_xy.any():
        stats["geo_unavailable"] = int(has_xy.sum())

    xy = has_xy.tolist()
    found_muni = [m if pd.notna(m) else None for m in found["MUNICIPALITY"]]
    found_cnty = [c if pd.notna(c) else None for c in found["COUNTY"]]

    for pos, rec in enumerate(clean_records):
        was_missing = rec[2] is None
        if xy[pos] and found_cnty[pos]:
            if found_cnty[pos] == MIDDLESEX_COUNTY:        # inside Middlesex: keep bronze name, fill if missing
                stats["in_county"] += 1
                if was_missing:
                    rec[2] = found_muni[pos]
                    stats["geo_filled"] += 1
            else:                                          # other NJ county: real municipality + county
                stats["outside_county"] += 1
                rec[2] = found_muni[pos]
                if was_missing:
                    stats["geo_filled"] += 1
            rec[3] = found_cnty[pos]
        elif xy[pos]:                                      # both coordinates present but no polygon contains them
            stats["outside_unmatched"] += 1
            rec[3] = NOT_DEFINED
            if was_missing:
                rec[2] = NOT_DEFINED
                stats["not_defined"] += 1
        else:                                              # latitude or longitude NULL
            stats["no_coords"] += 1
            rec[3] = NOT_DEFINED
            if was_missing or FORCE_NOT_DEFINED_WHEN_COORD_NULL:
                rec[2] = NOT_DEFINED
                stats["not_defined"] += 1

    return clean_records, error_records, stats


def load_silver_gis_properties(conn, run_id, batch_id):
    start_time = time.time()
    start_dt = datetime.now()
    cursor = conn.cursor()
    src_table = "BRZ_GIS_COUNTY_PROPERTIES"
    tgt_table = "SILVER_GIS_PROPERTIES"
    print(f"\n[3/4] Processing {src_table} -> {tgt_table}...")

    df = pd.read_sql(f"SELECT * FROM {CONFIG['schema']}.{src_table}", conn)
    rows_read = len(df)

    boundaries = load_municipal_boundaries()
    clean_records, error_records, stats = build_gis_records(df, run_id, batch_id, boundaries)

    insert_sql = f"""
        INSERT INTO {CONFIG['schema']}.{tgt_table} (
            PROPERTY_ID, PROPERTY_CODE, MUNICIPALITY, COUNTY, LATITUDE, LONGITUDE,
            ZONING_CODE, LOT_SIZE_SQFT, ASSESSED_VALUE, FLOOD_ZONE, LAND_USE_TYPE,
            LAST_SURVEY_DATE, SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE
        ) VALUES (
            :1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13, :14, :15, :16
        )
    """
    batch_size = CONFIG["batch_size"]
    for i in range(0, len(clean_records), batch_size):
        cursor.executemany(insert_sql, clean_records[i:i + batch_size])

    end_time = time.time()
    end_dt = datetime.now()
    duration_sec = round(end_time - start_time, 3)
    elapsed_ms = int(duration_sec * 1000)

    audit_id = insert_audit_record(
        cursor, run_id, 1, 3, src_table, tgt_table,
        start_dt, end_dt, duration_sec, rows_read,
        len(clean_records), 0, 0
    )
    insert_process_log(cursor, audit_id, run_id, start_dt, tgt_table, 'INGEST_START', f'Ingesting raw records from {src_table}', rows_read, 0)
    insert_process_log(cursor, audit_id, run_id, end_dt, tgt_table, 'DQ_REPAIR_SUMMARY',
                       f"geo repaired={stats['geo_repaired']}, geo nulled={stats['geo_nulled']}, "
                       f"dates repaired={stats['date_repaired']}, dates nulled={stats['date_nulled']}, "
                       f"municipality via geopandas={stats['geo_filled']}, '{NOT_DEFINED}'={stats['not_defined']}, "
                       f"unavailable boundaries={stats['geo_unavailable']}",
                       len(clean_records), 0, 'WARNING' if stats['geo_unavailable'] else 'INFO')
    insert_process_log(cursor, audit_id, run_id, end_dt, tgt_table, 'COUNTY_SUMMARY',
                       f"county {MIDDLESEX_COUNTY}={stats['in_county']}, other NJ county={stats['outside_county']}, "
                       f"no boundary match={stats['outside_unmatched']}, coordinates missing={stats['no_coords']}",
                       len(clean_records), 0, 'WARNING' if stats['geo_unavailable'] else 'INFO')
    insert_process_log(cursor, audit_id, run_id, end_dt, tgt_table, 'LOAD_COMPLETE', f'Successfully loaded {len(clean_records)} records into {tgt_table}', len(clean_records), elapsed_ms)
    insert_error_logs(cursor, error_records, audit_id)      # empty for GIS: repairs are not errors

    conn.commit()
    cursor.close()
    print(f"  Loaded {len(clean_records)} rows into {tgt_table} "
          f"(geo repaired: {stats['geo_repaired']}, geo nulled: {stats['geo_nulled']}, "
          f"dates repaired: {stats['date_repaired']}, dates nulled: {stats['date_nulled']}, "
          f"geopandas municipalities: {stats['geo_filled']}, '{NOT_DEFINED}': {stats['not_defined']}, "
          f"county {MIDDLESEX_COUNTY}: {stats['in_county']}, other county: {stats['outside_county']}, "
          f"no boundary match: {stats['outside_unmatched']}, coords missing: {stats['no_coords']}, "
          f"elapsed: {duration_sec}s)")


# =============================================================================
# TABLE 4: SILVER_EMPLOYEE_CATEGORIES
# =============================================================================
def load_silver_employee_categories(conn, run_id, batch_id):
    start_time = time.time()
    start_dt = datetime.now()
    cursor = conn.cursor()
    src_table = "BRZ_EMPLOYEE_CATEGORY"
    tgt_table = "SILVER_EMPLOYEE_CATEGORIES"
    print(f"\n[4/4] Processing {src_table} -> {tgt_table}...")

    df = pd.read_sql(f"SELECT * FROM {CONFIG['schema']}.{src_table}", conn)
    rows_read = len(df)

    cursor.execute(f"SELECT DEPT_ID FROM {CONFIG['schema']}.SILVER_DEPARTMENTS")
    valid_dept_ids = {r[0] for r in cursor.fetchall()}

    clean_records = []
    error_records = []
    rows_rejected = 0

    for idx, row in df.iterrows():
        cat_id = int(row['EMPLOYEE_CATEGORY_ID'])
        dept_id = int(row['DEPT_ID']) if not pd.isna(row['DEPT_ID']) else None
        row_dict = {k: (None if pd.isna(v) else str(v)) for k, v in row.to_dict().items()}
        json_row = json.dumps(row_dict)

        if dept_id is not None and dept_id not in valid_dept_ids:
            rows_rejected += 1
            error_records.append([
                None, run_id, datetime.now(), src_table, tgt_table,
                str(cat_id), 'DEPT_ID', 'FK_VIOLATION', 'FK_EMPCAT_DEPT',
                f'Referenced DEPT_ID {dept_id} does not exist in SILVER_DEPARTMENTS',
                str(dept_id), json_row, json_row,
                'ERROR', 'N', None, None
            ])
            continue

        cat_code = str(row['CATEGORY_CODE']).strip().upper() if not pd.isna(row['CATEGORY_CODE']) else None
        cat_name = str(row['CATEGORY_NAME']).strip() if not pd.isna(row['CATEGORY_NAME']) else ""
        description = str(row['DESCRIPTION']).strip() if not pd.isna(row['DESCRIPTION']) else None

        clean_records.append([
            cat_id, cat_code, cat_name, description, dept_id,
            batch_id, src_table, date.today(), None
        ])

    insert_sql = f"""
        INSERT INTO {CONFIG['schema']}.{tgt_table} (
            EMPLOYEE_CATEGORY_ID, CATEGORY_CODE, CATEGORY_NAME, DESCRIPTION, DEPT_ID,
            SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE
        ) VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9)
    """
    cursor.executemany(insert_sql, clean_records)

    end_time = time.time()
    end_dt = datetime.now()
    duration_sec = round(end_time - start_time, 3)
    elapsed_ms = int(duration_sec * 1000)

    audit_id = insert_audit_record(
        cursor, run_id, 1, 4, src_table, tgt_table,
        start_dt, end_dt, duration_sec, rows_read,
        len(clean_records), 0, rows_rejected
    )

    insert_process_log(cursor, audit_id, run_id, start_dt, tgt_table, 'INGEST_START', f'Ingesting raw records from {src_table}', rows_read, 0)
    insert_process_log(cursor, audit_id, run_id, end_dt, tgt_table, 'LOAD_COMPLETE', f'Successfully loaded {len(clean_records)} records into {tgt_table}', len(clean_records), elapsed_ms)

    insert_error_logs(cursor, error_records, audit_id)

    conn.commit()
    cursor.close()
    print(f"  Loaded {len(clean_records)} clean rows into {tgt_table} (FK integrity verified, elapsed: {duration_sec}s)")


# =============================================================================
# VERIFICATION & REPORTING
# =============================================================================
def run_verification(conn):
    """Run verification query and display row counts."""
    cursor = conn.cursor()
    verification_sql = f"""
        SELECT 'SILVER_DEPARTMENTS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT FROM {CONFIG['schema']}.SILVER_DEPARTMENTS UNION ALL
        SELECT 'SILVER_VENDORS', COUNT(*) FROM {CONFIG['schema']}.SILVER_VENDORS UNION ALL
        SELECT 'SILVER_GIS_PROPERTIES', COUNT(*) FROM {CONFIG['schema']}.SILVER_GIS_PROPERTIES UNION ALL
        SELECT 'SILVER_EMPLOYEE_CATEGORIES', COUNT(*) FROM {CONFIG['schema']}.SILVER_EMPLOYEE_CATEGORIES UNION ALL
        SELECT 'SILVER_AUDIT_LOG', COUNT(*) FROM {CONFIG['schema']}.SILVER_AUDIT_LOG UNION ALL
        SELECT 'SILVER_PROCESS_LOG', COUNT(*) FROM {CONFIG['schema']}.SILVER_PROCESS_LOG UNION ALL
        SELECT 'SILVER_ERROR_LOG', COUNT(*) FROM {CONFIG['schema']}.SILVER_ERROR_LOG
    """
    cursor.execute(verification_sql)
    results = cursor.fetchall()
    cursor.close()

    print("\n" + "=" * 60)
    print("           SILVER LAYER L1 VERIFICATION RESULTS")
    print("=" * 60)
    print(f"{'TABLE NAME':<32} | {'ACTUAL COUNT':<14} | {'STATUS'}")
    print("-" * 60)

    expected_map = {
        'SILVER_DEPARTMENTS': 6,
        'SILVER_VENDORS': 2100,
        'SILVER_GIS_PROPERTIES': 30120,
        'SILVER_EMPLOYEE_CATEGORIES': 22,
    }

    all_matched = True
    for tbl, cnt in results:
        exp = expected_map.get(tbl)
        if exp is None:                      # control tables: informational only
            print(f"{tbl:<32} | {cnt:<14} | (info)")
            continue
        match_str = "MATCH" if cnt == exp else f"DIFF (exp {exp})"
        if cnt != exp:
            all_matched = False
        print(f"{tbl:<32} | {cnt:<14} | {match_str}")
    print("=" * 60)
    return all_matched


# =============================================================================
# MAIN ORCHESTRATOR
# =============================================================================
def main():
    total_start = time.time()
    run_id = f"RUN_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    batch_id = int(time.time())

    print("=" * 70)
    print(f"MIDDLESEX COUNTY LAKEHOUSE - SILVER LEVEL 1 ETL PIPELINE")
    print(f"Schema: {CONFIG['schema']} | Run ID: {run_id} | Batch ID: {batch_id}")
    print("=" * 70)

    conn = get_connection()
    try:
        # Step 0: Clean slate
        clear_silver_tables(conn)

        # Step 1: SILVER_DEPARTMENTS
        load_silver_departments(conn, run_id, batch_id)

        # Step 2: SILVER_VENDORS
        load_silver_vendors(conn, run_id, batch_id)

        # Step 3: SILVER_GIS_PROPERTIES
        load_silver_gis_properties(conn, run_id, batch_id)

        # Step 4: SILVER_EMPLOYEE_CATEGORIES
        load_silver_employee_categories(conn, run_id, batch_id)

        # Step 5: Verification Query
        success = run_verification(conn)

        total_elapsed = round(time.time() - total_start, 2)
        print(f"\nPipeline finished in {total_elapsed} seconds.")
        if success:
            print(">>> ALL TARGET COUNTS VERIFIED SUCCESSFULLY! <<<")
        else:
            print(">>> NOTICE: Some counts differed from target. Check logs above. <<<")

    except Exception as e:
        print(f"\nFATAL PIPELINE ERROR: {e}")
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
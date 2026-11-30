"""
=============================================================================
Middlesex County Lakehouse - Silver Layer Level 2 ETL Pipeline  (v2)
=============================================================================
Loads (in FK order)  -  Bronze (DEAUG26_RAMANA.BRZ_*)  ->  Silver Level 2
  1. SILVER_OFFICES                    <- BRZ_OFFICE
  2. SILVER_RESIDENTS                  <- BRZ_RESIDENT_COMPLAINT_INFO
     SILVER_RESIDENTS_ORPHAN           <- residents whose PROPERTY_ID is not in SILVER_GIS_PROPERTIES
  3. SILVER_RESIDENT_ALIAS_MAP         <- re-keyed duplicate residents
  4. SILVER_BUSINESSES                 <- BRZ_ECONOMIC_BUSINESS_REGISTRY
     SILVER_BUSINESSES_ORPHAN          <- businesses whose PROPERTY_ID is not in SILVER_GIS_PROPERTIES
  5. SILVER_BUSINESS_ALIAS_MAP         <- re-keyed duplicate businesses (alias id -> master id)
  6. SILVER_TAX_ASSESSMENTS            <- BRZ_TAX_BOARD_ASSESSMENTS
     SILVER_TAX_ASSESSMENTS_ORPHAN     <- assessments whose PROPERTY_ID is not in SILVER_GIS_PROPERTIES
  7. SILVER_COUNTY_BONDS               <- BRZ_FINANCIAL_MANAGEMENT_BONDS_DEBT
  8. SILVER_SCHOOLS_METRICS            <- BRZ_SCHOOLS_SUPERINTENDENT_METRICS

Prerequisite: Level 1 loaded (SILVER_DEPARTMENTS, SILVER_GIS_PROPERTIES) and the
4 new tables created (orphan tables + SILVER_BUSINESS_ALIAS_MAP).

What changed vs v1
  * Orphan PROPERTY_ID: main row is still loaded with PROPERTY_ID = NULL (so child tables work),
    and the FULL row with the ORIGINAL property id is also stored in the *_ORPHAN table.
    Nothing is written to SILVER_ERROR_LOG for this any more (problem is solved).
  * Re-keyed duplicate businesses: stored in SILVER_BUSINESS_ALIAS_MAP (alias -> master).
    Nothing is written to SILVER_ERROR_LOG for this any more.
  * Bonds with empty BOND_CODE: a code is generated (BOND-<id>) and the row is loaded.
    Bonds without a numeric BOND_ID are counted as rejected but not written to SILVER_ERROR_LOG.
  * Counts of all of the above are kept in SILVER_PROCESS_LOG (DQ_REPAIR_SUMMARY).
=============================================================================
"""
import os
import time
import json
import re
import html
import math
import difflib
import calendar
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, date, timedelta
import oracledb
import pandas as pd

# =============================================================================
# CONFIGURATION
# =============================================================================
CONFIG = {
    "host": os.getenv("ORACLE_HOST", "ec2-3-111-0-185.ap-south-1.compute.amazonaws.com"),
    "port": int(os.getenv("ORACLE_PORT", "1521")),
    "service_name": os.getenv("ORACLE_SERVICE", "orcl"),
    "user": os.getenv("ORACLE_USER", "deaug26_ramana"),
    "password": os.getenv("ORACLE_PASSWORD", "deaug26_ramana"),
    "schema": os.getenv("ORACLE_SCHEMA", "DEAUG26_RAMANA"),
    "batch_size": 500,
}

NOT_DEFINED = "Not Defined"
PUBLIC_SAFETY_DEPT_ID = 4
DEPT_REMAP = {7: 4}                        # duplicate department 7 (DEPT_PSH) -> official department 4
OFFICE_DEPT_OVERRIDES = {23: PUBLIC_SAFETY_DEPT_ID}
OFFICE_KEEP_DUPLICATE_CODES = False        # True -> keep identical codes (requires dropping UQ_OFFC_1)
BOND_CODE_PREFIX = "BOND"                  # generated code = BOND-000245

TAX_BILLED_MAX = 25_000_000
PER_PUPIL_MAX = 150_000

LEGAL_MUNICIPALITIES = [
    'Carteret', 'Cranbury', 'Dunellen', 'East Brunswick', 'Edison',
    'Helmetta', 'Highland Park', 'Jamesburg', 'Metuchen', 'Middlesex',
    'Milltown', 'Monroe', 'New Brunswick', 'North Brunswick', 'Old Bridge',
    'Perth Amboy', 'Piscataway', 'Plainsboro', 'Sayreville', 'South Amboy',
    'South Brunswick', 'South Plainfield', 'South River', 'Spotswood', 'Woodbridge'
]
_NORM_TOWNS = {re.sub(r"[^a-z]", "", t.lower()): t for t in LEGAL_MUNICIPALITIES}
_TEXT_TOWNS = sorted([t for t in LEGAL_MUNICIPALITIES if t != "Middlesex"], key=len, reverse=True)

_STATE_PAIRS = ("AL:Alabama,AK:Alaska,AZ:Arizona,AR:Arkansas,CA:California,CO:Colorado,CT:Connecticut,"
                "DE:Delaware,DC:District of Columbia,FL:Florida,GA:Georgia,HI:Hawaii,ID:Idaho,IL:Illinois,"
                "IN:Indiana,IA:Iowa,KS:Kansas,KY:Kentucky,LA:Louisiana,ME:Maine,MD:Maryland,MA:Massachusetts,"
                "MI:Michigan,MN:Minnesota,MS:Mississippi,MO:Missouri,MT:Montana,NE:Nebraska,NV:Nevada,"
                "NH:New Hampshire,NJ:New Jersey,NM:New Mexico,NY:New York,NC:North Carolina,ND:North Dakota,"
                "OH:Ohio,OK:Oklahoma,OR:Oregon,PA:Pennsylvania,RI:Rhode Island,SC:South Carolina,"
                "SD:South Dakota,TN:Tennessee,TX:Texas,UT:Utah,VT:Vermont,VA:Virginia,WA:Washington,"
                "WV:West Virginia,WI:Wisconsin,WY:Wyoming")
STATE_CODES = {p.split(":")[0] for p in _STATE_PAIRS.split(",")}
STATE_NAME_TO_CODE = {p.split(":")[1].lower(): p.split(":")[0] for p in _STATE_PAIRS.split(",")}

# =============================================================================
# DATABASE + LOG HELPERS
# =============================================================================
def get_connection():
    conn = oracledb.connect(user=CONFIG["user"], password=CONFIG["password"], host=CONFIG["host"],
                            port=CONFIG["port"], service_name=CONFIG["service_name"])
    cur = conn.cursor()
    cur.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {CONFIG['schema']}")
    cur.close()
    return conn


def clear_level2(conn):
    """Delete Level 2 data (child -> parent) and ONLY the Level 2 control-table rows."""
    cur = conn.cursor()
    sch = CONFIG["schema"]
    print("\n--- Clearing existing Level 2 records (Level 1 is left untouched) ---")
    for tbl in ["SILVER_RESIDENT_ALIAS_MAP", "SILVER_RESIDENTS_ORPHAN", "SILVER_RESIDENTS",
                "SILVER_OFFICES",
                "SILVER_BUSINESS_ALIAS_MAP", "SILVER_BUSINESSES_ORPHAN", "SILVER_BUSINESSES",
                "SILVER_TAX_ASSESSMENTS_ORPHAN", "SILVER_TAX_ASSESSMENTS",
                "SILVER_COUNTY_BONDS", "SILVER_SCHOOLS_METRICS"]:
        try:
            cur.execute(f"DELETE FROM {sch}.{tbl}")
            print(f"  Cleared {tbl}")
        except Exception as e:
            print(f"  Warning clearing {tbl} (clear Level 3+ tables first if they reference it): {e}")
    sub = f"SELECT AUDIT_LOG_ID FROM {sch}.SILVER_AUDIT_LOG WHERE LOAD_LEVEL = 2"
    for tbl in ("SILVER_PROCESS_LOG", "SILVER_ERROR_LOG"):
        cur.execute(f"DELETE FROM {sch}.{tbl} WHERE AUDIT_LOG_ID IN ({sub})")
    cur.execute(f"DELETE FROM {sch}.SILVER_AUDIT_LOG WHERE LOAD_LEVEL = 2")
    conn.commit()
    cur.close()
    print("Level 2 clean-slate committed.")


def insert_audit_record(cursor, run_id, level, order, src_table, tgt_table, start_time, end_time, duration_sec,
                        rows_read, rows_inserted, rows_dups, rows_rejected, status='SUCCESS', err_summary=None):
    id_var = cursor.var(oracledb.NUMBER)
    cursor.execute(f"""
        INSERT INTO {CONFIG['schema']}.SILVER_AUDIT_LOG (
            PIPELINE_RUN_ID, LOAD_LEVEL, LOAD_ORDER, SOURCE_TABLE_NAME, TARGET_TABLE_NAME,
            LOAD_STATUS, LOAD_START_TIME, LOAD_END_TIME, DURATION_SECONDS,
            ROWS_READ, ROWS_INSERTED, ROWS_UPDATED, ROWS_DUPLICATE_REMOVED, ROWS_REJECTED,
            IS_FULL_LOAD, LOADED_BY, ERROR_SUMMARY
        ) VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13, :14, :15, :16, :17)
        RETURNING AUDIT_LOG_ID INTO :18
    """, [run_id, level, order, src_table, tgt_table, status, start_time, end_time, duration_sec,
          rows_read, rows_inserted, 0, rows_dups, rows_rejected, 'Y', CONFIG['user'], err_summary, id_var])
    return int(id_var.getvalue()[0])


def insert_process_log(cursor, audit_id, run_id, timestamp, tgt_table, step_name, message,
                       rows_affected=0, elapsed_ms=0, level='INFO'):
    cursor.execute(f"""
        INSERT INTO {CONFIG['schema']}.SILVER_PROCESS_LOG (
            AUDIT_LOG_ID, PIPELINE_RUN_ID, LOG_TIMESTAMP, LOG_LEVEL,
            TARGET_TABLE_NAME, STEP_NAME, MESSAGE, ROWS_AFFECTED, ELAPSED_MS
        ) VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9)
    """, [audit_id, run_id, timestamp, level, tgt_table, step_name, message[:3900], rows_affected, elapsed_ms])


def insert_error_logs(cursor, error_records, audit_id):
    if not error_records:
        return
    sql = f"""
        INSERT INTO {CONFIG['schema']}.SILVER_ERROR_LOG (
            AUDIT_LOG_ID, PIPELINE_RUN_ID, ERROR_TIMESTAMP, SOURCE_TABLE_NAME,
            TARGET_TABLE_NAME, SOURCE_RECORD_KEY, COLUMN_NAME, ERROR_TYPE,
            ERROR_CODE, ERROR_MESSAGE, RAW_VALUE, RAW_RECORD, ROW_VALUES,
            ERROR_SEVERITY, IS_RESOLVED, RESOLVED_DATE, RESOLVED_BY
        ) VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13, :14, :15, :16, :17)
    """
    for i in range(0, len(error_records), 500):
        batch = []
        for rec in error_records[i:i + 500]:
            rec[0] = audit_id
            batch.append(rec)
        cursor.executemany(sql, batch)


def raw_str(v):
    return None if (v is None or (not isinstance(v, str) and pd.isna(v))) else str(v)


def make_error(run_id, src, tgt, key, col, etype, code, msg, raw_value, row, severity="WARNING", resolved="Y"):
    js = json.dumps({k: raw_str(v) for k, v in row.items() if not str(k).startswith("_")}, default=str)
    return [None, run_id, datetime.now(), src, tgt, str(key)[:200], col, etype, code, msg[:4000],
            None if raw_value is None else str(raw_value)[:4000], js, js, severity, resolved,
            date.today() if resolved == "Y" else None, "ETL_PIPELINE" if resolved == "Y" else None]


def make_insert(table, cols):
    names = [c.strip() for c in cols.split(",")]
    ph = ",".join(f":{i}" for i in range(1, len(names) + 1))
    return f"INSERT INTO {CONFIG['schema']}.{table} ({', '.join(names)}) VALUES ({ph})"


def finish_load(conn, cur, run_id, order, src, tgt, t0, start_dt, rows_read, records, errors, insert_sql,
                rows_dups=0, rows_rejected=0, summaries=None):
    """Insert records, write audit / process / error logs, commit."""
    for i in range(0, len(records), CONFIG["batch_size"]):
        cur.executemany(insert_sql, records[i:i + CONFIG["batch_size"]])
    end_dt = datetime.now()
    dur = round(time.time() - t0, 3)
    audit_id = insert_audit_record(cur, run_id, 2, order, src, tgt, start_dt, end_dt, dur,
                                   rows_read, len(records), rows_dups, rows_rejected)
    insert_process_log(cur, audit_id, run_id, start_dt, tgt, 'INGEST_START', f'Ingesting raw records from {src}', rows_read, 0)
    for step, msg in (summaries or []):
        insert_process_log(cur, audit_id, run_id, end_dt, tgt, step, msg, len(records), 0)
    insert_process_log(cur, audit_id, run_id, end_dt, tgt, 'LOAD_COMPLETE',
                       f'Successfully loaded {len(records)} records into {tgt}', len(records), int(dur * 1000))
    insert_error_logs(cur, errors, audit_id)
    conn.commit()
    cur.close()
    return dur


def load_side_table(conn, run_id, order, src, tgt, records, insert_sql, note):
    """Load an orphan / alias side table with its own audit row."""
    t0, start_dt = time.time(), datetime.now()
    cur = conn.cursor()
    for i in range(0, len(records), CONFIG["batch_size"]):
        cur.executemany(insert_sql, records[i:i + CONFIG["batch_size"]])
    end_dt = datetime.now()
    dur = round(time.time() - t0, 3)
    audit_id = insert_audit_record(cur, run_id, 2, order, src, tgt, start_dt, end_dt, dur,
                                   len(records), len(records), 0, 0)
    insert_process_log(cur, audit_id, run_id, end_dt, tgt, 'SIDE_TABLE', note, len(records), 0)
    insert_process_log(cur, audit_id, run_id, end_dt, tgt, 'LOAD_COMPLETE',
                       f'Successfully loaded {len(records)} records into {tgt}', len(records), int(dur * 1000))
    conn.commit()
    cur.close()
    return dur


def fmt_stats(st):
    return ", ".join(f"{k}={v}" for k, v in sorted(st.items()) if v) or "no repairs needed"


def read_bronze(conn, table):
    return pd.read_sql(f"SELECT * FROM {CONFIG['schema']}.{table}", conn)


def fetch_id_set(cur, table, col):
    cur.execute(f"SELECT {col} FROM {CONFIG['schema']}.{table}")
    return {int(r[0]) for r in cur.fetchall() if r[0] is not None}


def load_gis_lookup(cur):
    cur.execute(f"SELECT PROPERTY_ID, MUNICIPALITY FROM {CONFIG['schema']}.SILVER_GIS_PROPERTIES")
    return {int(r[0]): r[1] for r in cur.fetchall()}

# =============================================================================
# GENERIC CLEANING HELPERS
# =============================================================================
_PLACEHOLDERS = {"", "NAN", "NONE", "NULL", "NAT", "N/A", "NA", "#N/A", "TBD", "TBA", "UNKNOWN", "-", "--", "?"}


def _is_null(v):
    return v is None or (not isinstance(v, str) and pd.isna(v))


def fix_mojibake(s):
    if "Ã" in s or "Â" in s:
        for enc in ("latin-1", "cp1252"):
            try:
                return s.encode(enc).decode("utf-8")
            except (UnicodeEncodeError, UnicodeDecodeError):
                continue
    return s


def clean_text(v):
    if _is_null(v):
        return None
    s = fix_mojibake(html.unescape(str(v)))
    s = re.sub(r"\s+", " ", s.replace("\xa0", " ")).strip()
    return None if s.upper() in _PLACEHOLDERS else s


def to_number(v, approx=False):
    s = clean_text(v)
    if s is None:
        return None
    s = s.upper().replace("USD", "").replace("$", "").replace(",", "").replace(" ", "")
    if approx:
        s = s.replace("~", "").replace("+", "")
    neg = s.startswith("(") and s.endswith(")")
    s = s.strip("()").rstrip("%")
    mult = 1.0
    if s and s[-1] in "KMB":
        mult = {"K": 1e3, "M": 1e6, "B": 1e9}[s[-1]]
        s = s[:-1]
    try:
        n = float(s) * mult
    except ValueError:
        return None
    if not math.isfinite(n):
        return None
    return -n if neg else n


def to_int(v):
    n = to_number(v)
    if n is None or n != int(n):
        return None
    return int(n)


def to_flag(v):
    s = clean_text(v)
    if s is None:
        return None
    u = s.upper().replace(".", "")
    if u in ("1", "Y", "YES", "TRUE", "T", "ON", "10"[:0] + "1.0"):
        return 1
    if u in ("0", "N", "NO", "FALSE", "F", "OFF", "0.0"):
        return 0
    return None


_SMALL = {"and", "of", "the", "for", "to", "in", "on", "at", "by", "a", "an", "or"}
_ACRONYMS = {"IT", "HR", "GIS", "EMS", "OEM", "DPW", "LLC", "LLP", "LP", "PC", "USA", "NJ", "NY", "MD", "ME",
             "DA", "CPA", "II", "III", "IV", "CFO", "ADA", "K-12", "PSD", "BOE", "DMD", "DDS"}
_WORD_RE = re.compile(r"[^\W\d_]+(?:'[^\W\d_]+)?")


def smart_title(s):
    if s is None:
        return None
    out = []
    for i, w in enumerate(s.split(" ")):
        bare = re.sub(r"[^\w&-]", "", w).upper()
        if bare in _ACRONYMS:
            out.append(w.upper())
        elif i > 0 and w.lower() in _SMALL:
            out.append(w.lower())
        else:
            out.append(_WORD_RE.sub(lambda m: m.group(0).capitalize(), w.lower()))
    return " ".join(out)


def tidy_label(v):
    s = clean_text(v)
    if s is None:
        return None
    return smart_title(s) if (s.isupper() or s.islower()) else s


def std_ref_code(v):
    s = clean_text(v)
    return re.sub(r"\s+", "", s).upper() if s else None


def std_office_code(v):
    s = clean_text(v)
    if not s:
        return None
    return re.sub(r"-{2,}", "-", re.sub(r"\s+", "-", s)).strip("-").upper()


def match_rules(raw, rules, keep_unmatched=True):
    s = clean_text(raw)
    if s is None:
        return None
    low = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    low = re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", low)).strip()
    for pattern, label in rules:
        if re.search(pattern, low):
            return label
    return smart_title(s) if keep_unmatched else None


CONTACT_RULES = [(r"e ?mail", "Email"), (r"text|sms|message", "Text Message"),
                 (r"phone|call|voice|tel", "Phone"), (r"mail|post|letter|paper", "Mail")]
INTAKE_RULES = [(r"web|portal|online|website|internet", "Web Portal"), (r"e ?mail", "Email"),
                (r"phone|call|hotline|tel", "Phone"), (r"person|walk|counter|office|visit|desk", "In-Person"),
                (r"mail|letter|post|paper|fax", "Mail")]
RESIDENT_STATUS_RULES = [(r"^inact|^in active|^i$", "Inactive"), (r"^act|^a$", "Active"),
                         (r"^pend|^p$", "Pending"), (r"^susp|^s$", "Suspended"), (r"^clos|^c$", "Closed")]
BUSINESS_STATUS_RULES = [(r"^inact|^in active|^dorm|^susp", "Inactive"), (r"^act|^a$", "Active"),
                         (r"^clos|^cl$|^dissol|^terminat", "Closed")]
PROPERTY_CLASS_RULES = [(r"^vac|^1$", "Vacant"), (r"^res|^2$|^2[a-c]$", "Residential"),
                        (r"farm|agri|^3[ab]$", "Farm"), (r"^comm|^4a$", "Commercial"), (r"^ind|^4b$", "Industrial")]
LANGUAGE_RULES = [(r"^eng|^en$", "English"), (r"^esp|^spa|^es$", "Spanish"), (r"^guj", "Gujarati"),
                  (r"^hin", "Hindi"), (r"^por", "Portuguese"), (r"^kor", "Korean"), (r"^chi|^man|^can|^zh", "Chinese"),
                  (r"^ara", "Arabic"), (r"^tag|^fil", "Tagalog"), (r"^pol", "Polish"), (r"^rus", "Russian"),
                  (r"^urd", "Urdu"), (r"^ben", "Bengali"), (r"^tel", "Telugu"), (r"^tam", "Tamil"),
                  (r"^pun", "Punjabi"), (r"^fre|^fra", "French"), (r"^ita", "Italian"),
                  (r"^hai|^cre", "Haitian Creole"), (r"^viet", "Vietnamese"), (r"^jap", "Japanese")]


def _tokens(s):
    return re.findall(r"[a-z0-9]+", s.lower())


def norm_sorted(s):
    return " ".join(sorted(t for t in _tokens(s) if t not in ("and", "the")))


_DISTRICT_STOP = {"board", "of", "education", "psd", "public", "school", "schools", "district", "sd", "boe",
                  "the", "township", "twp", "borough", "boro", "city", "and"}
_SCHOOL_ABBR = {"sch": "school", "hs": "high", "ms": "middle", "es": "elementary", "elem": "elementary",
                "intermed": "intermediate", "jr": "junior", "sr": "senior", "ctr": "center"}
_BANK_STOP = {"the", "na", "n", "a", "company", "co", "corp", "corporation", "inc", "and", "of"}


def norm_district(s):
    return " ".join(t for t in _tokens(s) if t not in _DISTRICT_STOP)


def norm_school(s):
    return " ".join(t for t in (_SCHOOL_ABBR.get(x, x) for x in _tokens(s)) if t not in ("school", "the", "of", "and"))


def norm_bank(s):
    return " ".join(sorted(t for t in _tokens(s) if t not in _BANK_STOP))


def build_canonical_map(values, normalizer, fuzzy_cutoff=0.9):
    counts = Counter(v for v in values if v)
    groups = defaultdict(Counter)
    for raw, n in counts.items():
        groups[normalizer(raw) or raw.lower()][raw] += n
    masters, merged = [], {}
    for key in sorted(groups, key=lambda k: -sum(groups[k].values())):
        target = None
        for m in masters:
            if re.findall(r"\d+", key) == re.findall(r"\d+", m) and \
                    difflib.SequenceMatcher(None, key, m).ratio() >= fuzzy_cutoff:
                target = m
                break
        if target is None:
            masters.append(key)
            target = key
        merged[key] = target
    final = defaultdict(Counter)
    for key, c in groups.items():
        final[merged[key]].update(c)
    canon = {}
    for c in final.values():
        best = c.most_common(1)[0][0]
        for raw in c:
            canon[raw] = best
    return canon

# ---- municipality ------------------------------------------------------------------------------
_MUNI_NOISE = re.compile(r"\b(township|twp|borough|boro|city|town|village|of|the)\b")


def std_municipality(raw):
    s = clean_text(raw)
    if s is None:
        return None
    s = re.sub(r"[._,()\-]", " ", s.lower())
    s = re.sub(r"\s+", " ", _MUNI_NOISE.sub(" ", s)).strip()
    s = re.sub(r"^(s|so)\s+", "south ", s)
    s = re.sub(r"^(n|no)\s+", "north ", s)
    s = re.sub(r"^e\s+", "east ", s)
    key = re.sub(r"[^a-z]", "", s)
    if not key:
        return None
    if key in _NORM_TOWNS:
        return _NORM_TOWNS[key]
    close = difflib.get_close_matches(key, list(_NORM_TOWNS), n=1, cutoff=0.8)
    return _NORM_TOWNS[close[0]] if close else None


def muni_from_text(*texts):
    for t in texts:
        low = (clean_text(t) or "").lower()
        if not low:
            continue
        for town in _TEXT_TOWNS:
            if town.lower() in low:
                return town
        if re.search(r"middlesex (borough|boro)", low):
            return "Middlesex"
    return None


def resolve_municipality(raw, prop_municipality=None, *texts):
    m = std_municipality(raw)
    if m:
        return m
    if prop_municipality and prop_municipality != NOT_DEFINED:
        return prop_municipality
    return muni_from_text(*texts) or NOT_DEFINED

# ---- people / contact fields -----------------------------------------------------------------
_TITLES = re.compile(r"^(dr|mr|mrs|ms|miss|prof|rev)\.?\s+", re.I)


def std_person_name(raw, first=False):
    s = clean_text(raw)
    if s is None:
        return None
    s = _TITLES.sub("", s)
    s = re.sub(r"[^\w\s'\-\.]|[\d_]", "", s)
    s = re.sub(r"\s+", " ", s).strip(" .-'")
    if first:
        s = re.sub(r"\s+[A-Za-z]\.?$", "", s)
    return s.title() if s else None


EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(\.[A-Za-z0-9\-]+)+$")
_GENERIC_EMAILS = {"unknown@example.com", "test@test.com", "noemail@example.com", "none@none.com", "na@na.com"}


def std_email(raw):
    s = clean_text(raw)
    if s is None:
        return None
    s = re.sub(r"\s+at\s+", "@", s.lower())
    tok = next((t for t in re.split(r"[;,\s]+", s) if "@" in t), None)
    if not tok:
        return None
    tok = re.sub(r"\.{2,}", ".", tok.strip("<>."))
    return tok if EMAIL_RE.match(tok) and tok not in _GENERIC_EMAILS else None


_FAKE_PHONES = {"1234567890", "0123456789", "9876543210"}


def std_phone(raw):
    s = clean_text(raw)
    if s is None:
        return None
    first = re.split(r"\s*(?:/|;|,|&|\bor\b|\band\b)\s*", s, maxsplit=1, flags=re.I)[0]
    first = re.sub(r"(?i)(ext\.?|x)\s*\d+.*$", "", first)
    digits = re.sub(r"\D", "", first)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10 or digits in _FAKE_PHONES or len(set(digits)) == 1 or digits.startswith("000"):
        return None
    return f"{digits[:3]}-{digits[3:6]}-{digits[6:]}"


def std_zip(raw):
    s = clean_text(raw)
    if s is None:
        return None
    if re.fullmatch(r"\d+\.0+", s):
        s = s.split(".")[0]
    d = re.sub(r"\D", "", s)
    if len(d) in (4, 5):
        return d.zfill(5)
    if len(d) == 9:
        return d[:5]
    if len(d) == 8:
        return d[:4].zfill(5)
    return None


def std_state(raw):
    s = clean_text(raw)
    if s is None:
        return None
    k = re.sub(r"[^a-z ]", "", s.lower()).strip()
    k2 = k.replace(" ", "")
    if k2 in ("nj", "newjersey"):
        return "NJ"
    if k2.upper() in STATE_CODES:
        return k2.upper()
    return STATE_NAME_TO_CODE.get(k, s.upper()[:50])


_BAD_STREETS = {"NO FIXED ADDRESS", "SAME AS ABOVE", "123 MAIN ST", "123 MAIN STREET", "HOMELESS"}


def std_street(raw):
    s = clean_text(raw)
    return None if s is None or s.upper() in _BAD_STREETS else s


_WORD_NUM = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8,
             "nine": 9, "ten": 10, "eleven": 11, "twelve": 12}


def std_household(raw):
    s = clean_text(raw)
    if s is None:
        return None
    low = s.lower().strip("+ ")
    n = _WORD_NUM.get(low)
    if n is None:
        f = to_number(s, approx=True)
        n = None if f is None else int(round(f))
    return n if n is not None and 1 <= n <= 15 else None


def std_year(raw):
    s = clean_text(raw)
    if s is None:
        return None
    m = re.search(r"(19|20)\d{2}", s) or re.search(r"\d{2}", s)
    if not m:
        return None
    y = int(m.group(0))
    y = y if y >= 1000 else 2000 + y
    return y if 1990 <= y <= date.today().year + 1 else None


def std_academic_year(raw):
    s = clean_text(raw)
    if s is None:
        return None
    nums = re.findall(r"\d{4}|\d{2}", s)
    if not nums:
        return None
    y1 = int(nums[0])
    y1 = y1 if y1 >= 1000 else 2000 + y1
    return f"{y1}-{(y1 + 1) % 100:02d}" if 1990 <= y1 <= date.today().year + 1 else None


def std_rating(raw):
    s = clean_text(raw)
    if s is None:
        return None
    u = re.sub(r"TRIPLE[\s\-]*A", "AAA", s.upper())
    m = re.search(r"(?<![A-Z])(AAA|AA|A|BBB|BB|B|CCC|CC|C)([+\-]?)(?![A-Z])", u)
    return (m.group(1) + m.group(2)) if m else u[:50]

# =============================================================================
# DATE PARSING / REPAIR
# =============================================================================
_DATE_NULL_TOKENS = {"", "NAN", "NONE", "NAT", "NULL", "N/A", "NA", "TBD", "TBA", "UNKNOWN", "-", "--", "?"}
_DATE_TEXT_FORMATS = [
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d %H:%M:%S.%f",
    "%d-%b-%Y", "%d-%B-%Y", "%d %b %Y", "%d %B %Y", "%b %d %Y", "%b %d, %Y", "%B %d, %Y", "%B %d %Y",
    "%d-%b-%y", "%b %d, %y", "%Y%m%d",
]
MIN_VALID_DATE = date(1900, 1, 2)


def _safe_date(y, m, d):
    if not (1 <= m <= 12) or y < 1 or y > 9999 or d < 1:
        return None, False
    last = calendar.monthrange(y, m)[1]
    if d > last:
        return date(y, m, last), True
    return date(y, m, d), False


def parse_and_repair_date(raw_date, allow_future=False):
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
    if re.fullmatch(r"[0\-/\.: ]+", s):
        return None, "DQ_DATE_SENTINEL", f"Missing/sentinel placeholder date '{s}' converted to NULL"

    result, repaired, note = None, False, None
    m = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[T\s].*)?$", s)
    m2 = re.match(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{4}|\d{2})(?:\s.*)?$", s)
    if m:
        y, a, b = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if a > 12 and b <= 12:
            a, b, repaired, note = b, a, True, f"Swapped day/month in '{s}'"
        result, clamped = _safe_date(y, a, b)
        if clamped:
            repaired, note = True, f"Day overflow in '{s}' clamped to end of month"
    elif m2:
        a, b, yy = int(m2.group(1)), int(m2.group(2)), m2.group(3)
        y = int(yy) if len(yy) == 4 else (2000 + int(yy) if int(yy) <= 69 else 1900 + int(yy))
        mo, d = (b, a) if a > 12 else (a, b)
        result, clamped = _safe_date(y, mo, d)
        if clamped:
            repaired, note = True, f"Day overflow in '{s}' clamped to end of month"
        if len(yy) == 2:
            repaired, note = True, note or f"Two-digit year in '{s}' expanded"
    elif re.fullmatch(r"\d{9,10}(\.\d+)?", s):
        result = (datetime(1970, 1, 1) + timedelta(seconds=float(s))).date()
    else:
        for fmt in _DATE_TEXT_FORMATS:
            try:
                result = datetime.strptime(s, fmt).date()
                break
            except ValueError:
                continue
        if result is None:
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


def count_date(st, prefix, code):
    if code == "DQ_DATE_REPAIRED":
        st[f"{prefix}_date_repaired"] += 1
    elif code:
        st[f"{prefix}_date_nulled"] += 1

# =============================================================================
# DUPLICATE HANDLING
# =============================================================================
def split_duplicates(df, id_col, code_col=None, code_fn=None):
    work = df.copy()
    work["_id"] = work[id_col].map(to_int)
    data_cols = [c for c in df.columns if not c.startswith("BRZ_")]
    bad_id = work[work["_id"].isna()]
    work = work[work["_id"].notna()]
    exact_mask = work.duplicated(subset=data_cols, keep="first")
    n_exact = int(exact_mask.sum())
    work = work[~exact_mask].sort_values("_id", kind="stable")
    same_mask = work.duplicated(subset=["_id"], keep="first")
    same_rows = work[same_mask]
    work = work[~same_mask].copy()
    rekeyed = []
    if code_col:
        work["_code"] = work[code_col].map(code_fn)
        has = work["_code"].notna()
        dup_mask = has & work.duplicated(subset=["_code"], keep="first")
        first_id = work[has & ~dup_mask].set_index("_code")["_id"].to_dict()
        for row in work[dup_mask].to_dict("records"):
            rekeyed.append((int(row["_id"]), int(first_id[row["_code"]]), row))
        work = work[~dup_mask]
    return {"unique": work, "bad_id": bad_id, "exact": n_exact, "same_id_rows": same_rows, "rekeyed": rekeyed}


def log_duplicates(d, run_id, src, tgt, id_col, tag, errors, log_rekeyed=True, log_bad_id=True):
    """Write non-record rows, repeated ids and (optionally) re-keyed duplicates to the error log."""
    if log_bad_id:
        for row in d["bad_id"].to_dict("records"):
            if all(clean_text(v) is None for k, v in row.items() if not str(k).startswith(("BRZ_", "_"))):
                continue
            errors.append(make_error(run_id, src, tgt, row.get(id_col), id_col, "NULL_VALUE", f"DQ_{tag}_NON_RECORD",
                                     f"Row has no numeric {id_col} (TOTAL / footer line) - not a data record",
                                     row.get(id_col), row))
    for row in d["same_id_rows"].to_dict("records"):
        errors.append(make_error(run_id, src, tgt, row["_id"], id_col, "DUPLICATE_KEY", f"DQ_{tag}_DUP_ID",
                                 f"{id_col} repeated with different content - first occurrence kept",
                                 row[id_col], row))
    if log_rekeyed:
        for dup_id, master_id, row in d["rekeyed"]:
            errors.append(make_error(run_id, src, tgt, dup_id, id_col, "DUPLICATE_KEY", f"DQ_{tag}_REKEYED_DUP",
                                     f"Same code as {id_col} {master_id} under new id {dup_id}; "
                                     f"row dropped, master {master_id} kept", dup_id, row))


def dup_count(d):
    return d["exact"] + len(d["same_id_rows"]) + len(d["rekeyed"])

# =============================================================================
# SILVER_OFFICES
# =============================================================================
def load_silver_offices(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_OFFICE", "SILVER_OFFICES"
    print(f"\n[1/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)
    valid_depts = fetch_id_set(cur, "SILVER_DEPARTMENTS", "DEPT_ID")

    d = split_duplicates(df, "OFFICE_ID")
    errors, records, st = [], [], Counter()
    log_duplicates(d, run_id, src, tgt, "OFFICE_ID", "OFFC", errors)
    rejected = len(d["bad_id"])

    for row in d["unique"].to_dict("records"):
        oid = int(row["_id"])
        name = smart_title(clean_text(row["OFFICE_NAME"]))
        code = std_office_code(row["OFFICE_CODE"])
        if not name or not code:
            rejected += 1
            errors.append(make_error(run_id, src, tgt, oid, "OFFICE_NAME/OFFICE_CODE", "NULL_VALUE",
                                     "DQ_OFFC_NO_NAME_CODE", "Office name or code is empty", None, row, "ERROR", "N"))
            continue
        dept = to_int(row["DEPT_ID"])
        dept = DEPT_REMAP.get(dept, dept)
        if dept is None or dept not in valid_depts:
            fixed = OFFICE_DEPT_OVERRIDES.get(oid)
            if fixed is None and "medical examiner" in name.lower():
                fixed = PUBLIC_SAFETY_DEPT_ID
            if fixed in valid_depts:
                errors.append(make_error(run_id, src, tgt, oid, "DEPT_ID", "DQ_RULE", "DQ_OFFC_DEPT_FILLED",
                                         f"OFFICE_ID {oid} had DEPT_ID '{row['DEPT_ID']}' - set to DEPT_ID {fixed} "
                                         f"(Public Safety & Health)", row["DEPT_ID"], row))
                dept = fixed
                st["dept_filled"] += 1
            else:
                rejected += 1
                errors.append(make_error(run_id, src, tgt, oid, "DEPT_ID", "FK_VIOLATION", "DQ_OFFC_NO_DEPT",
                                         f"DEPT_ID '{row['DEPT_ID']}' does not exist in SILVER_DEPARTMENTS",
                                         row["DEPT_ID"], row, "ERROR", "N"))
                continue
        records.append([oid, code, name, dept, batch_id, src, date.today(), None])

    seen = {}
    for rec in sorted(records, key=lambda r: r[0]):
        if rec[1] in seen and not OFFICE_KEEP_DUPLICATE_CODES:
            original = rec[1]
            rec[1] = f"{original}-DUP{rec[0]}"[:100]
            errors.append(make_error(run_id, src, tgt, rec[0], "OFFICE_CODE", "DUPLICATE_KEY", "DQ_OFFC_DUP_CODE",
                                     f"Code '{original}' is shared with OFFICE_ID {seen[original]}; row kept because other "
                                     f"tables use it - code made unique as '{rec[1]}'", original,
                                     {"OFFICE_ID": rec[0], "OFFICE_CODE": original, "OFFICE_NAME": rec[2]}))
            st["dup_code_suffixed"] += 1
        else:
            seen.setdefault(rec[1], rec[0])

    sql = make_insert(tgt, "OFFICE_ID, OFFICE_CODE, OFFICE_NAME, DEPT_ID, SLV_BATCH_ID, SLV_SOURCE_TABLE, "
                           "SLV_LOAD_DATE, SLV_UPDATED_DATE")
    dur = finish_load(conn, cur, run_id, 1, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, [("DQ_REPAIR_SUMMARY", fmt_stats(st))])
    print(f"  Loaded {len(records)} rows into {tgt} ({fmt_stats(st)}, elapsed: {dur}s)")

# =============================================================================
# SILVER_RESIDENTS (+ SILVER_RESIDENTS_ORPHAN)
# =============================================================================
RESIDENT_COLS = ("RESIDENT_ID, RESIDENT_CODE, FIRST_NAME, LAST_NAME, DATE_OF_BIRTH, EMAIL, PHONE, STREET_ADDRESS, UNIT, "
                 "MUNICIPALITY, STATE, ZIP_CODE, PROPERTY_ID, IS_PROPERTY_OWNER, HOUSEHOLD_SIZE, "
                 "PREFERRED_CONTACT_METHOD, PREFERRED_LANGUAGE, INTAKE_CHANNEL, CONSENT_TO_CONTACT, REGISTERED_DATE, "
                 "RESIDENT_STATUS, TOTAL_COMPLAINTS_FILED, SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE")
RES_PROP_IDX = 12


def load_silver_residents(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_RESIDENT_COMPLAINT_INFO", "SILVER_RESIDENTS"
    print(f"\n[2/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)
    props = load_gis_lookup(cur)

    d = split_duplicates(df, "RESIDENT_ID", "RESIDENT_CODE", std_ref_code)
    errors, records, orphans, st = [], [], [], Counter()
    log_duplicates(d, run_id, src, tgt, "RESIDENT_ID", "RESI", errors, log_rekeyed=False)
    rejected = len(d["bad_id"])

    for row in d["unique"].to_dict("records"):
        rid = int(row["_id"])
        code = row["_code"]
        if not code:
            rejected += 1
            errors.append(make_error(run_id, src, tgt, rid, "RESIDENT_CODE", "NULL_VALUE", "DQ_RESI_NO_CODE",
                                     "RESIDENT_CODE is empty", None, row, "ERROR", "N"))
            continue

        dob, c1, _ = parse_and_repair_date(row["DATE_OF_BIRTH"])
        reg, c2, _ = parse_and_repair_date(row["REGISTERED_DATE"])
        count_date(st, "dob", c1)
        count_date(st, "registered", c2)
        if dob and reg and reg < dob:
            st["registered_before_birth"] += 1

        email = std_email(row["EMAIL"])
        if email is None and clean_text(row["EMAIL"]) is not None:
            st["email_nulled"] += 1
        phone = std_phone(row["PHONE"])
        if phone is None and clean_text(row["PHONE"]) is not None:
            st["phone_nulled"] += 1

        prop_id = to_int(row["PROPERTY_ID"])
        orig_prop = None
        if prop_id is not None and prop_id not in props:
            orig_prop = prop_id                       # keep the original id in the orphan table
            prop_id = None
            st["orphan_property_stored"] += 1

        household = std_household(row["HOUSEHOLD_SIZE"])
        if household is None and clean_text(row["HOUSEHOLD_SIZE"]) is not None:
            st["household_nulled"] += 1
        complaints = to_int(row["TOTAL_COMPLAINTS_FILED"])
        if complaints is None or not (0 <= complaints <= 50):
            if complaints is not None:
                st["complaints_nulled"] += 1
            complaints = None

        rec = [
            rid, code,
            std_person_name(row["FIRST_NAME"], first=True), std_person_name(row["LAST_NAME"]),
            dob, email, phone, std_street(row["STREET_ADDRESS"]), clean_text(row["UNIT"]),
            resolve_municipality(row["MUNICIPALITY"]), std_state(row["STATE"]), std_zip(row["ZIP_CODE"]),
            prop_id, to_flag(row["IS_PROPERTY_OWNER"]), household,
            match_rules(row["PREFERRED_CONTACT_METHOD"], CONTACT_RULES),
            match_rules(row["PREFERRED_LANGUAGE"], LANGUAGE_RULES),
            match_rules(row["INTAKE_CHANNEL"], INTAKE_RULES),
            to_flag(row["CONSENT_TO_CONTACT"]), reg,
            match_rules(row["RESIDENT_STATUS"], RESIDENT_STATUS_RULES), complaints,
            batch_id, src, date.today(), None]
        records.append(rec)
        if orig_prop is not None:
            o = list(rec)
            o[RES_PROP_IDX] = orig_prop
            orphans.append(o)

    loaded_ids = {r[0] for r in records}
    alias_pairs = [(a, m) for a, m, _ in d["rekeyed"] if m in loaded_ids]

    sql = make_insert(tgt, RESIDENT_COLS)
    summaries = [("DQ_REPAIR_SUMMARY", fmt_stats(st)),
                 ("DUPLICATE_SUMMARY", f"exact duplicates removed={d['exact']}, same-id conflicts={len(d['same_id_rows'])}, "
                                       f"re-keyed duplicates moved to alias map={len(d['rekeyed'])}")]
    dur = finish_load(conn, cur, run_id, 2, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, summaries)
    print(f"  Loaded {len(records)} rows into {tgt} ({fmt_stats(st)}; {len(alias_pairs)} aliases, elapsed: {dur}s)")

    otgt = "SILVER_RESIDENTS_ORPHAN"
    load_side_table(conn, run_id, 3, src, otgt, orphans, make_insert(otgt, RESIDENT_COLS),
                    "Residents whose PROPERTY_ID is not in SILVER_GIS_PROPERTIES (original id kept here)")
    print(f"  Loaded {len(orphans)} rows into {otgt}")
    return alias_pairs

# =============================================================================
# SILVER_RESIDENT_ALIAS_MAP
# =============================================================================
def load_silver_resident_alias_map(conn, run_id, batch_id, alias_pairs):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_RESIDENT_COMPLAINT_INFO", "SILVER_RESIDENT_ALIAS_MAP"
    print(f"\n[4/11] Building {tgt} (derived)...")
    records = [[a, m, "RE-KEYED DUPLICATE: same RESIDENT_CODE as master", batch_id,
                "DERIVED (BRZ_RESIDENT_COMPLAINT_INFO)", date.today(), None] for a, m in alias_pairs]
    sql = make_insert(tgt, "ALIAS_RESIDENT_ID, MASTER_RESIDENT_ID, MERGE_REASON, SLV_BATCH_ID, SLV_SOURCE_TABLE, "
                           "SLV_LOAD_DATE, SLV_UPDATED_DATE")
    dur = finish_load(conn, cur, run_id, 4, src, tgt, t0, start_dt, len(alias_pairs), records, [], sql, 0, 0)
    print(f"  Loaded {len(records)} alias rows into {tgt} (elapsed: {dur}s)")

# =============================================================================
# SILVER_BUSINESSES (+ SILVER_BUSINESSES_ORPHAN)
# =============================================================================
BUSINESS_COLS = ("BUSINESS_ID, BUSINESS_CODE, BUSINESS_NAME, PROPERTY_ID, MUNICIPALITY, INDUSTRY_SECTOR, EMPLOYEE_COUNT, "
                 "ESTIMATED_ANNUAL_REVENUE, IS_ENTERPRISE_ZONE, REGISTERED_DATE, STATUS, SLV_BATCH_ID, SLV_SOURCE_TABLE, "
                 "SLV_LOAD_DATE, SLV_UPDATED_DATE")
BUS_PROP_IDX = 3


def load_silver_businesses(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_ECONOMIC_BUSINESS_REGISTRY", "SILVER_BUSINESSES"
    print(f"\n[5/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)
    props = load_gis_lookup(cur)

    d = split_duplicates(df, "BUSINESS_ID", "BUSINESS_CODE", std_ref_code)
    errors, records, orphans, st = [], [], [], Counter()
    log_duplicates(d, run_id, src, tgt, "BUSINESS_ID", "BUSN", errors, log_rekeyed=False)   # re-keyed -> alias map
    rejected = len(d["bad_id"])
    rows = d["unique"].to_dict("records")

    sector_map = build_canonical_map([tidy_label(r["INDUSTRY_SECTOR"]) for r in rows], norm_sorted)

    for row in rows:
        bid = int(row["_id"])
        code = row["_code"]
        name = clean_text(row["BUSINESS_NAME"])
        if name and (name.isupper() or name.islower()):
            name = smart_title(name)
        if not code or not name:
            rejected += 1
            errors.append(make_error(run_id, src, tgt, bid, "BUSINESS_CODE/BUSINESS_NAME", "NULL_VALUE",
                                     "DQ_BUSN_NO_CODE_NAME", "Business code or name is empty (NOT NULL in silver)",
                                     None, row, "ERROR", "N"))
            continue

        prop_id = to_int(row["PROPERTY_ID"])
        orig_prop = None
        if prop_id is not None and prop_id not in props:
            orig_prop = prop_id
            prop_id = None
            st["orphan_property_stored"] += 1

        emp_raw = clean_text(row["EMPLOYEE_COUNT"])
        emp = to_number(emp_raw, approx=True)
        if emp_raw and re.search(r"[~+]", emp_raw):
            st["employee_count_converted"] += 1
        emp = int(round(emp)) if emp is not None and 0 <= emp < 1e8 else None

        rev_raw = clean_text(row["ESTIMATED_ANNUAL_REVENUE"])
        rev = to_number(rev_raw)
        if rev_raw and re.search(r"[KMB]$", rev_raw.upper()):
            st["revenue_converted"] += 1
        rev = round(rev, 2) if rev is not None and 0 <= rev < 1e16 else None

        reg, c1, _ = parse_and_repair_date(row["REGISTERED_DATE"])
        count_date(st, "registered", c1)

        rec = [
            bid, code, name, prop_id,
            resolve_municipality(row["MUNICIPALITY"], props.get(prop_id) if prop_id else None),
            sector_map.get(tidy_label(row["INDUSTRY_SECTOR"])), emp, rev, to_flag(row["IS_ENTERPRISE_ZONE"]), reg,
            match_rules(row["STATUS"], BUSINESS_STATUS_RULES), batch_id, src, date.today(), None]
        records.append(rec)
        if orig_prop is not None:
            o = list(rec)
            o[BUS_PROP_IDX] = orig_prop
            orphans.append(o)

    loaded_ids = {r[0] for r in records}
    alias_pairs = [(a, m) for a, m, _ in d["rekeyed"] if m in loaded_ids]

    sql = make_insert(tgt, BUSINESS_COLS)
    summaries = [("DQ_REPAIR_SUMMARY", fmt_stats(st)),
                 ("DUPLICATE_SUMMARY", f"exact duplicates removed={d['exact']}, same-id conflicts={len(d['same_id_rows'])}, "
                                       f"re-keyed duplicates moved to alias map={len(d['rekeyed'])}")]
    dur = finish_load(conn, cur, run_id, 5, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, summaries)
    print(f"  Loaded {len(records)} rows into {tgt} ({fmt_stats(st)}; {len(alias_pairs)} aliases, elapsed: {dur}s)")

    otgt = "SILVER_BUSINESSES_ORPHAN"
    load_side_table(conn, run_id, 6, src, otgt, orphans, make_insert(otgt, BUSINESS_COLS),
                    "Businesses whose PROPERTY_ID is not in SILVER_GIS_PROPERTIES (original id kept here)")
    print(f"  Loaded {len(orphans)} rows into {otgt}")
    return alias_pairs


def load_silver_business_alias_map(conn, run_id, batch_id, alias_pairs):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_ECONOMIC_BUSINESS_REGISTRY", "SILVER_BUSINESS_ALIAS_MAP"
    print(f"\n[7/11] Building {tgt} (derived)...")
    records = [[a, m, "RE-KEYED DUPLICATE: same BUSINESS_CODE as master", batch_id,
                "DERIVED (BRZ_ECONOMIC_BUSINESS_REGISTRY)", date.today(), None] for a, m in alias_pairs]
    sql = make_insert(tgt, "ALIAS_BUSINESS_ID, MASTER_BUSINESS_ID, MERGE_REASON, SLV_BATCH_ID, SLV_SOURCE_TABLE, "
                           "SLV_LOAD_DATE, SLV_UPDATED_DATE")
    dur = finish_load(conn, cur, run_id, 7, src, tgt, t0, start_dt, len(alias_pairs), records, [], sql, 0, 0)
    print(f"  Loaded {len(records)} alias rows into {tgt} (elapsed: {dur}s)")

# =============================================================================
# SILVER_TAX_ASSESSMENTS (+ SILVER_TAX_ASSESSMENTS_ORPHAN)
# =============================================================================
TAX_COLS = ("ASSESSMENT_ID, ASSESSMENT_CODE, TAX_YEAR, PROPERTY_ID, MUNICIPALITY, PROPERTY_CLASS, LAND_ASSESSED_VAL, "
            "IMPROVEMENT_ASSESSED_VAL, TOTAL_ASSESSED_VAL, EQUALIZATION_RATIO_PCT, ANNUAL_TAX_BILLED, "
            "PAYMENT_DELINQUENT_FLAG, SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE")
TAX_PROP_IDX = 3


def load_silver_tax_assessments(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_TAX_BOARD_ASSESSMENTS", "SILVER_TAX_ASSESSMENTS"
    print(f"\n[8/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)
    props = load_gis_lookup(cur)

    d = split_duplicates(df, "ASSESSMENT_ID", "ASSESSMENT_CODE", std_ref_code)
    errors, records, orphans, st = [], [], [], Counter()
    log_duplicates(d, run_id, src, tgt, "ASSESSMENT_ID", "TAXA", errors, log_rekeyed=False)
    rejected = len(d["bad_id"])

    def money(v):
        n = to_number(v)
        return round(n, 2) if n is not None and 0 <= n < 1e13 else None

    for row in d["unique"].to_dict("records"):
        aid = int(row["_id"])
        code = row["_code"]
        if not code:
            rejected += 1
            errors.append(make_error(run_id, src, tgt, aid, "ASSESSMENT_CODE", "NULL_VALUE", "DQ_TAXA_NO_CODE",
                                     "ASSESSMENT_CODE is empty", None, row, "ERROR", "N"))
            continue

        prop_id = to_int(row["PROPERTY_ID"])
        orig_prop = None
        if prop_id is not None and prop_id not in props:
            orig_prop = prop_id
            prop_id = None
            st["orphan_property_stored"] += 1

        land, impr, total = money(row["LAND_ASSESSED_VAL"]), money(row["IMPROVEMENT_ASSESSED_VAL"]), money(row["TOTAL_ASSESSED_VAL"])
        if land is not None and impr is not None:
            calc = round(land + impr, 2)
            if total is None or abs(total - calc) > 0.005:
                st["total_recomputed"] += 1
            total = calc

        ratio = to_number(row["EQUALIZATION_RATIO_PCT"])
        if ratio is not None and 0 < ratio <= 2:
            ratio *= 100
            st["ratio_fraction_scaled"] += 1
        if ratio is not None and not (5 <= ratio <= 200):
            ratio = None
            st["ratio_nulled"] += 1

        tax = to_number(row["ANNUAL_TAX_BILLED"])
        if tax is not None and (tax <= 0 or tax > TAX_BILLED_MAX or (total and tax > total)):
            tax = None
            st["tax_billed_nulled"] += 1

        rec = [
            aid, code, std_year(row["TAX_YEAR"]), prop_id,
            resolve_municipality(row["MUNICIPALITY"], props.get(prop_id) if prop_id else None),
            match_rules(row["PROPERTY_CLASS"], PROPERTY_CLASS_RULES), land, impr, total,
            None if ratio is None else round(ratio, 3), None if tax is None else round(tax, 2),
            to_flag(row["PAYMENT_DELINQUENT_FLAG"]), batch_id, src, date.today(), None]
        records.append(rec)
        if orig_prop is not None:
            o = list(rec)
            o[TAX_PROP_IDX] = orig_prop
            orphans.append(o)

    sql = make_insert(tgt, TAX_COLS)
    summaries = [("DQ_REPAIR_SUMMARY", fmt_stats(st)),
                 ("DUPLICATE_SUMMARY", f"exact duplicates removed={d['exact']}, same-id conflicts={len(d['same_id_rows'])}, "
                                       f"re-keyed duplicates dropped={len(d['rekeyed'])}")]
    dur = finish_load(conn, cur, run_id, 8, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, summaries)
    print(f"  Loaded {len(records)} rows into {tgt} ({fmt_stats(st)}, elapsed: {dur}s)")

    otgt = "SILVER_TAX_ASSESSMENTS_ORPHAN"
    load_side_table(conn, run_id, 9, src, otgt, orphans, make_insert(otgt, TAX_COLS),
                    "Assessments whose PROPERTY_ID is not in SILVER_GIS_PROPERTIES (original id kept here)")
    print(f"  Loaded {len(orphans)} rows into {otgt}")

# =============================================================================
# SILVER_COUNTY_BONDS
# =============================================================================
def load_silver_county_bonds(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_FINANCIAL_MANAGEMENT_BONDS_DEBT", "SILVER_COUNTY_BONDS"
    print(f"\n[10/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)
    valid_depts = fetch_id_set(cur, "SILVER_DEPARTMENTS", "DEPT_ID")

    d = split_duplicates(df, "BOND_ID", "BOND_CODE", std_ref_code)
    errors, records, st = [], [], Counter()
    log_duplicates(d, run_id, src, tgt, "BOND_ID", "BOND", errors, log_rekeyed=False, log_bad_id=False)
    rejected = len(d["bad_id"])                     # rows without a numeric BOND_ID: counted, not logged
    rows = d["unique"].to_dict("records")

    bank_map = build_canonical_map([tidy_label(r["TRUSTEE_BANK"]) for r in rows], norm_bank)
    used_codes = {r["_code"] for r in rows if r["_code"]}

    for row in rows:
        bid = int(row["_id"])
        code = row["_code"]
        if not code:                                # empty BOND_CODE -> generate it from the id, no error log
            code = f"{BOND_CODE_PREFIX}-{bid:06d}"
            if code in used_codes:
                code = f"{code}-{bid}"
            used_codes.add(code)
            st["bond_code_generated"] += 1

        issue, c1, _ = parse_and_repair_date(row["ISSUANCE_DATE"])
        mature, c2, _ = parse_and_repair_date(row["MATURITY_DATE"], allow_future=True)
        count_date(st, "issuance", c1)
        count_date(st, "maturity", c2)
        if issue and mature and mature <= issue:
            mature = None
            st["maturity_nulled_not_after_issue"] += 1

        principal = to_number(row["ORIGINAL_PRINCIPAL_AMOUNT"])
        if principal is not None and (principal <= 0 or principal >= 1e16):
            principal = None
            st["principal_nulled"] += 1

        coupon_raw = clean_text(row["COUPON_RATE_PCT"])
        coupon = to_number(coupon_raw)
        if coupon is not None:
            if "%" not in coupon_raw and 0 < coupon < 0.25:
                coupon = round(coupon * 100, 4)
                st["coupon_fraction_scaled"] += 1
            if coupon < 0 or coupon > 25:
                coupon = None
                st["coupon_nulled"] += 1

        service = to_number(row["ANNUAL_DEBT_SERVICE_AMOUNT"])
        if service is not None and (service <= 0 or service >= 1e16 or (principal and service > principal)):
            service = None
            st["debt_service_nulled"] += 1

        dept = to_int(row["DEPT_ID"])
        dept = DEPT_REMAP.get(dept, dept)
        if dept is not None and dept not in valid_depts:
            st["dept_invalid_nulled"] += 1
            dept = None

        records.append([
            bid, code, clean_text(row["SERIES_TITLE"]), issue, mature,
            None if principal is None else round(principal, 2), coupon,
            dept, None if service is None else round(service, 2),
            bank_map.get(tidy_label(row["TRUSTEE_BANK"])), std_rating(row["CREDIT_RATING"]),
            batch_id, src, date.today(), None])

    sql = make_insert(tgt, "BOND_ID, BOND_CODE, SERIES_TITLE, ISSUANCE_DATE, MATURITY_DATE, ORIGINAL_PRINCIPAL_AMOUNT, "
                           "COUPON_RATE_PCT, DEPT_ID, ANNUAL_DEBT_SERVICE_AMOUNT, TRUSTEE_BANK, CREDIT_RATING, "
                           "SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, SLV_UPDATED_DATE")
    summaries = [("DQ_REPAIR_SUMMARY", fmt_stats(st)),
                 ("DUPLICATE_SUMMARY", f"exact duplicates removed={d['exact']}, same-id conflicts={len(d['same_id_rows'])}, "
                                       f"re-keyed duplicates dropped={len(d['rekeyed'])}")]
    dur = finish_load(conn, cur, run_id, 10, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, summaries)
    print(f"  Loaded {len(records)} rows into {tgt} ({fmt_stats(st)}, elapsed: {dur}s)")

# =============================================================================
# SILVER_SCHOOLS_METRICS
# =============================================================================
def load_silver_schools_metrics(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_SCHOOLS_SUPERINTENDENT_METRICS", "SILVER_SCHOOLS_METRICS"
    print(f"\n[11/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)

    d = split_duplicates(df, "RECORD_ID", "RECORD_CODE", std_ref_code)
    errors, records, st = [], [], Counter()
    log_duplicates(d, run_id, src, tgt, "RECORD_ID", "SCHM", errors, log_rekeyed=False)
    rejected = len(d["bad_id"])
    rows = d["unique"].to_dict("records")

    district_map = build_canonical_map([tidy_label(r["DISTRICT_NAME"]) for r in rows], norm_district)
    school_map = build_canonical_map([tidy_label(r["SCHOOL_NAME"]) for r in rows], norm_school)

    for row in rows:
        rid = int(row["_id"])
        code = row["_code"]
        if not code:
            rejected += 1
            errors.append(make_error(run_id, src, tgt, rid, "RECORD_CODE", "NULL_VALUE", "DQ_SCHM_NO_CODE",
                                     "RECORD_CODE is empty", None, row, "ERROR", "N"))
            continue
        district = district_map.get(tidy_label(row["DISTRICT_NAME"]))
        school = school_map.get(tidy_label(row["SCHOOL_NAME"]))

        enroll = to_number(row["STUDENT_ENROLLMENT"], approx=True)
        enroll = int(round(enroll)) if enroll is not None and 0 < enroll < 99999 else None
        if enroll is None and clean_text(row["STUDENT_ENROLLMENT"]) is not None:
            st["enrollment_nulled"] += 1

        aid = to_number(row["STATE_AID_ALLOCATION"])
        aid = round(aid, 2) if aid is not None and 0 <= aid < 1e16 else None

        grad = to_number(row["GRADUATION_RATE_PCT"])
        if grad is not None and 0 < grad <= 1:
            grad *= 100
            st["graduation_fraction_scaled"] += 1
        if grad is not None and not (0 <= grad <= 100):
            grad = None
            st["graduation_nulled"] += 1

        ppe = to_number(row["PER_PUPIL_EXPENDITURE"])
        if ppe is not None and not (0 < ppe <= PER_PUPIL_MAX):
            ppe = None
            st["per_pupil_nulled"] += 1

        emp = to_int(row["EMPLOYEE_ID"])
        if emp is not None and (emp <= 0 or emp in (9999, 99999)):
            emp = None
            st["employee_id_nulled"] += 1

        budget = clean_text(row["BUDGET_LINE_CODE"])
        budget = re.sub(r"-{2,}", "-", re.sub(r"[\s_]+", "-", budget)).upper() if budget else None

        records.append([
            rid, code, district, school,
            resolve_municipality(row["MUNICIPALITY"], None, district, school),
            std_academic_year(row["ACADEMIC_YEAR"]), enroll, aid, budget,
            None if grad is None else round(grad, 2), None if ppe is None else round(ppe, 2), emp,
            batch_id, src, date.today(), None])

    sql = make_insert(tgt, "RECORD_ID, RECORD_CODE, DISTRICT_NAME, SCHOOL_NAME, MUNICIPALITY, ACADEMIC_YEAR, "
                           "STUDENT_ENROLLMENT, STATE_AID_ALLOCATION, BUDGET_LINE_CODE, GRADUATION_RATE_PCT, "
                           "PER_PUPIL_EXPENDITURE, EMPLOYEE_ID, SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, "
                           "SLV_UPDATED_DATE")
    summaries = [("DQ_REPAIR_SUMMARY", fmt_stats(st)),
                 ("DUPLICATE_SUMMARY", f"exact duplicates removed={d['exact']}, same-id conflicts={len(d['same_id_rows'])}, "
                                       f"re-keyed duplicates dropped={len(d['rekeyed'])}")]
    dur = finish_load(conn, cur, run_id, 11, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, summaries)
    print(f"  Loaded {len(records)} rows into {tgt} ({fmt_stats(st)}, elapsed: {dur}s)")

# =============================================================================
# VERIFICATION
# =============================================================================
def run_verification(conn):
    """read = inserted + duplicates removed + rejected, and the silver row count = inserted."""
    cur = conn.cursor()
    sch = CONFIG["schema"]
    cur.execute(f"""SELECT TARGET_TABLE_NAME, ROWS_READ, ROWS_INSERTED, ROWS_DUPLICATE_REMOVED, ROWS_REJECTED
                    FROM {sch}.SILVER_AUDIT_LOG WHERE LOAD_LEVEL = 2 ORDER BY LOAD_ORDER""")
    audits = cur.fetchall()
    print("\n" + "=" * 100)
    print("                              SILVER LAYER L2 VERIFICATION RESULTS")
    print("=" * 100)
    print(f"{'TABLE NAME':<34}|{'BRONZE':>8}|{'SILVER':>8}|{'DUPS':>7}|{'REJECTED':>9}| STATUS")
    print("-" * 100)
    ok_all = True
    for tbl, read, ins, dups, rej in audits:
        cur.execute(f"SELECT COUNT(*) FROM {sch}.{tbl}")
        actual = cur.fetchone()[0]
        ok = (read == ins + dups + rej) and (actual == ins)
        ok_all &= ok
        print(f"{tbl:<34}|{int(read):>8}|{actual:>8}|{int(dups):>7}|{int(rej):>9}| {'OK' if ok else 'CHECK'}")
    print("=" * 100)
    cur.close()
    return ok_all

# =============================================================================
# MAIN ORCHESTRATOR
# =============================================================================
def main():
    total_start = time.time()
    run_id = f"RUN_L2_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    batch_id = int(time.time())
    print("=" * 70)
    print("MIDDLESEX COUNTY LAKEHOUSE - SILVER LEVEL 2 ETL PIPELINE (v2)")
    print(f"Schema: {CONFIG['schema']} | Run ID: {run_id} | Batch ID: {batch_id}")
    print("=" * 70)

    conn = get_connection()
    try:
        clear_level2(conn)
        load_silver_offices(conn, run_id, batch_id)
        res_alias = load_silver_residents(conn, run_id, batch_id)
        load_silver_resident_alias_map(conn, run_id, batch_id, res_alias)
        bus_alias = load_silver_businesses(conn, run_id, batch_id)
        load_silver_business_alias_map(conn, run_id, batch_id, bus_alias)
        load_silver_tax_assessments(conn, run_id, batch_id)
        load_silver_county_bonds(conn, run_id, batch_id)
        load_silver_schools_metrics(conn, run_id, batch_id)

        ok = run_verification(conn)
        print(f"\nLevel 2 finished in {round(time.time() - total_start, 2)} seconds.")
        print(">>> ALL ROW COUNTS RECONCILE <<<" if ok else ">>> NOTICE: some counts do not reconcile - check logs above <<<")
    except Exception as e:
        print(f"\nFATAL PIPELINE ERROR: {e}")
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
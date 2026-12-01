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
  7. SILVER_COUNTY_BONDS                                                                        <- BRZ_FINANCIAL_MANAGEMENT_BONDS_DEBT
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
import sys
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
BOND_CODE_PREFIX = "BOND-MC"               # bond codes look like BOND-MC-00245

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


# =============================================================================
# LEVEL 2 TABLE DDL (created automatically when a table is missing; --recreate-tables drops + recreates them)
# =============================================================================
LEVEL2_DDL = [
    ("SILVER_OFFICES", [
        """CREATE TABLE @S.SILVER_OFFICES
(
    OFFICE_ID                       NUMBER(10) NOT NULL,
    OFFICE_CODE                     VARCHAR2(100) NOT NULL,
    OFFICE_NAME                     VARCHAR2(500) NOT NULL,
    DEPT_ID                         NUMBER(10) NOT NULL,
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_OFFC PRIMARY KEY (OFFICE_ID),
    CONSTRAINT UQ_OFFC_1 UNIQUE (OFFICE_CODE),
    CONSTRAINT FK_OFFC_DEPT FOREIGN KEY (DEPT_ID) REFERENCES @S.SILVER_DEPARTMENTS (DEPT_ID)
)""",
    ]),
    ("SILVER_RESIDENTS", [
        """CREATE TABLE @S.SILVER_RESIDENTS
(
    RESIDENT_ID                     NUMBER(10) NOT NULL,
    RESIDENT_CODE                   VARCHAR2(100) NOT NULL,
    FIRST_NAME                      VARCHAR2(200),
    LAST_NAME                       VARCHAR2(200),
    DATE_OF_BIRTH                   DATE,
    EMAIL                           VARCHAR2(300),
    PHONE                           VARCHAR2(50),
    STREET_ADDRESS                  VARCHAR2(500),
    UNIT                            VARCHAR2(100),
    MUNICIPALITY                    VARCHAR2(200),
    STATE                           VARCHAR2(50),
    ZIP_CODE                        VARCHAR2(20),
    PROPERTY_ID                     NUMBER(10),
    IS_PROPERTY_OWNER               NUMBER(1),
    HOUSEHOLD_SIZE                  NUMBER(3),
    PREFERRED_CONTACT_METHOD        VARCHAR2(100),
    PREFERRED_LANGUAGE              VARCHAR2(100),
    INTAKE_CHANNEL                  VARCHAR2(100),
    CONSENT_TO_CONTACT              NUMBER(1),
    REGISTERED_DATE                 DATE,
    RESIDENT_STATUS                 VARCHAR2(50),
    TOTAL_COMPLAINTS_FILED          NUMBER(6),
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_RESID PRIMARY KEY (RESIDENT_ID),
    CONSTRAINT FK_RESID_GISP FOREIGN KEY (PROPERTY_ID) REFERENCES @S.SILVER_GIS_PROPERTIES (PROPERTY_ID),
    CONSTRAINT CK_RESID_1 CHECK (IS_PROPERTY_OWNER IN (0,1)),
    CONSTRAINT CK_RESID_2 CHECK (CONSENT_TO_CONTACT IN (0,1))
)""",
    ]),
    ("SILVER_RESIDENT_ALIAS_MAP", [
        """CREATE TABLE @S.SILVER_RESIDENT_ALIAS_MAP
(
    ALIAS_RESIDENT_ID               NUMBER(10) NOT NULL,
    MASTER_RESIDENT_ID              NUMBER(10) NOT NULL,
    MERGE_REASON                    VARCHAR2(200),
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_RALIAS PRIMARY KEY (ALIAS_RESIDENT_ID),
    CONSTRAINT FK_RALIAS_RESID FOREIGN KEY (MASTER_RESIDENT_ID) REFERENCES @S.SILVER_RESIDENTS (RESIDENT_ID)
)""",
    ]),
    ("SILVER_RESIDENTS_ORPHAN", [
        """CREATE TABLE @S.SILVER_RESIDENTS_ORPHAN AS SELECT * FROM @S.SILVER_RESIDENTS WHERE 1 = 0""",
        """ALTER TABLE @S.SILVER_RESIDENTS_ORPHAN ADD CONSTRAINT PK_RESID_ORPH PRIMARY KEY (RESIDENT_ID)""",
    ]),
    ("SILVER_BUSINESSES", [
        """CREATE TABLE @S.SILVER_BUSINESSES
(
    BUSINESS_ID                     NUMBER(10) NOT NULL,
    BUSINESS_CODE                   VARCHAR2(100) NOT NULL,
    BUSINESS_NAME                   VARCHAR2(500) NOT NULL,
    PROPERTY_ID                     NUMBER(10),
    MUNICIPALITY                    VARCHAR2(200),
    INDUSTRY_SECTOR                 VARCHAR2(300),
    EMPLOYEE_COUNT                  NUMBER(8),
    ESTIMATED_ANNUAL_REVENUE        NUMBER(18,2),
    IS_ENTERPRISE_ZONE              NUMBER(1),
    REGISTERED_DATE                 DATE,
    STATUS                          VARCHAR2(50),
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_BUSN PRIMARY KEY (BUSINESS_ID),
    CONSTRAINT UQ_BUSN_1 UNIQUE (BUSINESS_CODE),
    CONSTRAINT FK_BUSN_GISP FOREIGN KEY (PROPERTY_ID) REFERENCES @S.SILVER_GIS_PROPERTIES (PROPERTY_ID),
    CONSTRAINT CK_BUSN_1 CHECK (IS_ENTERPRISE_ZONE IN (0,1))
)""",
    ]),
    ("SILVER_BUSINESS_ALIAS_MAP", [
        """CREATE TABLE @S.SILVER_BUSINESS_ALIAS_MAP
(
    ALIAS_BUSINESS_ID               NUMBER(10) NOT NULL,
    MASTER_BUSINESS_ID              NUMBER(10) NOT NULL,
    MERGE_REASON                    VARCHAR2(200),
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_BALIAS PRIMARY KEY (ALIAS_BUSINESS_ID),
    CONSTRAINT FK_BALIAS_BUSN FOREIGN KEY (MASTER_BUSINESS_ID) REFERENCES @S.SILVER_BUSINESSES (BUSINESS_ID)
)""",
    ]),
    ("SILVER_BUSINESSES_ORPHAN", [
        """CREATE TABLE @S.SILVER_BUSINESSES_ORPHAN AS SELECT * FROM @S.SILVER_BUSINESSES WHERE 1 = 0""",
        """ALTER TABLE @S.SILVER_BUSINESSES_ORPHAN ADD CONSTRAINT PK_BUSN_ORPH PRIMARY KEY (BUSINESS_ID)""",
    ]),
    ("SILVER_TAX_ASSESSMENTS", [
        """CREATE TABLE @S.SILVER_TAX_ASSESSMENTS
(
    ASSESSMENT_ID                   NUMBER(10) NOT NULL,
    ASSESSMENT_CODE                 VARCHAR2(100) NOT NULL,
    TAX_YEAR                        NUMBER(4),
    PROPERTY_ID                     NUMBER(10),
    MUNICIPALITY                    VARCHAR2(200),
    PROPERTY_CLASS                  VARCHAR2(100),
    LAND_ASSESSED_VAL               NUMBER(15,2),
    IMPROVEMENT_ASSESSED_VAL        NUMBER(15,2),
    TOTAL_ASSESSED_VAL              NUMBER(15,2),
    EQUALIZATION_RATIO_PCT          NUMBER(8,3),
    ANNUAL_TAX_BILLED               NUMBER(15,2),
    PAYMENT_DELINQUENT_FLAG         NUMBER(1),
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_TAXA PRIMARY KEY (ASSESSMENT_ID),
    CONSTRAINT FK_TAXA_GISP FOREIGN KEY (PROPERTY_ID) REFERENCES @S.SILVER_GIS_PROPERTIES (PROPERTY_ID),
    CONSTRAINT CK_TAXA_1 CHECK (PAYMENT_DELINQUENT_FLAG IN (0,1)),
    CONSTRAINT CK_TAXA_2 CHECK (TOTAL_ASSESSED_VAL = LAND_ASSESSED_VAL + IMPROVEMENT_ASSESSED_VAL)
)""",
    ]),
    ("SILVER_TAX_ASSESSMENTS_ORPHAN", [
        """CREATE TABLE @S.SILVER_TAX_ASSESSMENTS_ORPHAN AS SELECT * FROM @S.SILVER_TAX_ASSESSMENTS WHERE 1 = 0""",
        """ALTER TABLE @S.SILVER_TAX_ASSESSMENTS_ORPHAN ADD CONSTRAINT PK_TAXA_ORPH PRIMARY KEY (ASSESSMENT_ID)""",
    ]),
    ("SILVER_COUNTY_BONDS", [
        """CREATE TABLE @S.SILVER_COUNTY_BONDS
(
    BOND_ID                         NUMBER(10) NOT NULL,
    BOND_CODE                       VARCHAR2(100) NOT NULL,
    SERIES_TITLE                    VARCHAR2(500),
    ISSUANCE_DATE                   DATE,
    MATURITY_DATE                   DATE,
    ORIGINAL_PRINCIPAL_AMOUNT       NUMBER(18,2),
    COUPON_RATE_PCT                 NUMBER(8,4),
    DEPT_ID                         NUMBER(10),
    ANNUAL_DEBT_SERVICE_AMOUNT      NUMBER(18,2),
    TRUSTEE_BANK                    VARCHAR2(300),
    CREDIT_RATING                   VARCHAR2(50),
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_BOND PRIMARY KEY (BOND_ID),
    CONSTRAINT FK_BOND_DEPT FOREIGN KEY (DEPT_ID) REFERENCES @S.SILVER_DEPARTMENTS (DEPT_ID),
    CONSTRAINT CK_BOND_1 CHECK (MATURITY_DATE > ISSUANCE_DATE)
)""",
    ]),
    ("SILVER_SCHOOLS_METRICS", [
        """CREATE TABLE @S.SILVER_SCHOOLS_METRICS
(
    RECORD_ID                       NUMBER(10) NOT NULL,
    RECORD_CODE                     VARCHAR2(100) NOT NULL,
    DISTRICT_NAME                   VARCHAR2(300),
    SCHOOL_NAME                     VARCHAR2(300),
    MUNICIPALITY                    VARCHAR2(200),
    ACADEMIC_YEAR                   VARCHAR2(20),
    STUDENT_ENROLLMENT              NUMBER(8),
    STATE_AID_ALLOCATION            NUMBER(18,2),
    BUDGET_LINE_CODE                VARCHAR2(100),
    GRADUATION_RATE_PCT             NUMBER(5,2),
    PER_PUPIL_EXPENDITURE           NUMBER(15,2),
    EMPLOYEE_ID                     NUMBER(10),
    -- Silver audit columns
    SLV_BATCH_ID                    NUMBER,
    SLV_SOURCE_TABLE                VARCHAR2(100),
    SLV_LOAD_DATE                   DATE DEFAULT SYSDATE,
    SLV_UPDATED_DATE                DATE,
    CONSTRAINT PK_SCHM PRIMARY KEY (RECORD_ID),
    CONSTRAINT CK_SCHM_1 CHECK (GRADUATION_RATE_PCT BETWEEN 0 AND 100)
)""",
    ]),
]


USE_TRUNCATE = True    # True -> TRUNCATE the Level 2 tables (falls back to DELETE for tables that a foreign key points to)
ATOMIC_RUN = False     # TRUNCATE commits by itself, so one-transaction mode is off. Set USE_TRUNCATE=False + ATOMIC_RUN=True
                       # for a fully rollback-safe run.
#   ATOMIC_RUN meaning: True -> the whole Level 2 run is ONE transaction: old rows are deleted, new rows loaded and
                       # everything is committed only at the very end. Any failure rolls back to the previous data,
                       # so a failed / repeated run can never leave half-loaded or duplicated rows.


def commit_step(conn):
    """Commit after each table only when ATOMIC_RUN is off (main() does the single final commit otherwise)."""
    if not ATOMIC_RUN:
        conn.commit()


def ensure_level2_tables(conn, recreate=False):
    """Create any missing Level 2 table (and optionally drop + recreate all of them first)."""
    cur, sch = conn.cursor(), CONFIG["schema"]
    print("\n--- Checking Level 2 tables ---")
    if recreate:
        for tbl, _ in reversed(LEVEL2_DDL):
            cur.execute("SELECT COUNT(*) FROM all_tables WHERE owner = :1 AND table_name = :2", [sch.upper(), tbl])
            if cur.fetchone()[0]:
                cur.execute(f"DROP TABLE {sch}.{tbl} CASCADE CONSTRAINTS PURGE")
                print(f"  Dropped {tbl}")
    for tbl, stmts in LEVEL2_DDL:
        cur.execute("SELECT COUNT(*) FROM all_tables WHERE owner = :1 AND table_name = :2", [sch.upper(), tbl])
        if cur.fetchone()[0]:
            print(f"  OK       {tbl}")
            continue
        for s in stmts:
            cur.execute(s.replace("@S", sch))
        print(f"  Created  {tbl}")
    conn.commit()
    cur.close()


LEVEL2_TABLES_CHILD_FIRST = ["SILVER_RESIDENT_ALIAS_MAP", "SILVER_RESIDENTS_ORPHAN", "SILVER_RESIDENTS",
                             "SILVER_OFFICES",
                             "SILVER_BUSINESS_ALIAS_MAP", "SILVER_BUSINESSES_ORPHAN", "SILVER_BUSINESSES",
                             "SILVER_TAX_ASSESSMENTS_ORPHAN", "SILVER_TAX_ASSESSMENTS",
                             "SILVER_COUNTY_BONDS", "SILVER_SCHOOLS_METRICS"]


def find_dependent_tables(cur, sch, base_tables):
    """Every table (Level 3, 4, 5 ...) that has a foreign key - directly or indirectly - to one of base_tables.
    Returned children-first, so they can be cleared before their parents."""
    cur.execute("""SELECT c.table_name, p.table_name
                   FROM all_constraints c JOIN all_constraints p
                        ON c.r_constraint_name = p.constraint_name AND c.r_owner = p.owner
                   WHERE c.owner = :1 AND c.constraint_type = 'R'""", [sch.upper()])
    children = defaultdict(set)
    for child, parent in cur.fetchall():
        if child != parent:
            children[parent].add(child)
    order, seen = [], set(base_tables)

    def visit(t):
        for c in sorted(children.get(t, ())):
            if c not in seen:
                seen.add(c)
                visit(c)
                order.append(c)
    for t in base_tables:
        visit(t)
    return order


def clear_table(cur, sch, tbl):
    """TRUNCATE when allowed, otherwise DELETE. Errors are NOT swallowed: a table that cannot be emptied would
    otherwise make the following insert fail with ORA-00001 (unique constraint violated)."""
    if USE_TRUNCATE:
        try:
            cur.execute(f"TRUNCATE TABLE {sch}.{tbl}")                 # fast, commits immediately
            print(f"  Truncated {tbl}")
            return
        except oracledb.DatabaseError as e:
            if "ORA-02266" not in str(e):                             # 02266 = referenced by an enabled foreign key
                raise
    cur.execute(f"DELETE FROM {sch}.{tbl}")
    print(f"  Cleared   {tbl} (DELETE, {cur.rowcount} rows)")


def clear_level2(conn):
    """Empty the Level 2 tables (child -> parent) and ONLY the Level 2 control-table rows.
    Tables of Level 3+ that reference Level 2 are emptied first - they must be reloaded after Level 2 anyway."""
    cur = conn.cursor()
    sch = CONFIG["schema"]
    print("\n--- Clearing existing Level 2 records (Level 1 is left untouched) ---")
    dependents = find_dependent_tables(cur, sch, LEVEL2_TABLES_CHILD_FIRST)
    if dependents:
        print(f"  Tables that reference Level 2 (emptied first, reload them after this run): {', '.join(dependents)}")
    for tbl in dependents + LEVEL2_TABLES_CHILD_FIRST:
        clear_table(cur, sch, tbl)
    sub = f"SELECT AUDIT_LOG_ID FROM {sch}.SILVER_AUDIT_LOG WHERE LOAD_LEVEL = 2"
    for tbl in ("SILVER_PROCESS_LOG", "SILVER_ERROR_LOG"):
        cur.execute(f"DELETE FROM {sch}.{tbl} WHERE AUDIT_LOG_ID IN ({sub})")
    cur.execute(f"DELETE FROM {sch}.SILVER_AUDIT_LOG WHERE LOAD_LEVEL = 2")
    # safety check: every Level 2 table must now be empty
    for tbl in LEVEL2_TABLES_CHILD_FIRST:
        cur.execute(f"SELECT COUNT(*) FROM {sch}.{tbl}")
        left = cur.fetchone()[0]
        if left:
            raise RuntimeError(f"{tbl} still has {left} rows after clearing - aborting before loading duplicates")
    commit_step(conn)
    cur.close()
    print("Level 2 clean-slate done." )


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


def nan_to_none(records):
    """pandas NaN (a Python float) cannot be bound to VARCHAR/NUMBER columns by oracledb -> use None (NULL)."""
    for rec in records:
        for i, v in enumerate(rec):
            if isinstance(v, float) and v != v:
                rec[i] = None


def finish_load(conn, cur, run_id, order, src, tgt, t0, start_dt, rows_read, records, errors, insert_sql,
                rows_dups=0, rows_rejected=0, summaries=None):
    """Insert records, write audit / process / error logs, commit."""
    nan_to_none(records)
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
    commit_step(conn)
    cur.close()
    return dur


def load_side_table(conn, run_id, order, src, tgt, records, insert_sql, note):
    """Load an orphan / alias side table with its own audit row."""
    t0, start_dt = time.time(), datetime.now()
    cur = conn.cursor()
    nan_to_none(records)
    for i in range(0, len(records), CONFIG["batch_size"]):
        cur.executemany(insert_sql, records[i:i + CONFIG["batch_size"]])
    end_dt = datetime.now()
    dur = round(time.time() - t0, 3)
    audit_id = insert_audit_record(cur, run_id, 2, order, src, tgt, start_dt, end_dt, dur,
                                   len(records), len(records), 0, 0)
    insert_process_log(cur, audit_id, run_id, end_dt, tgt, 'SIDE_TABLE', note, len(records), 0)
    insert_process_log(cur, audit_id, run_id, end_dt, tgt, 'LOAD_COMPLETE',
                       f'Successfully loaded {len(records)} records into {tgt}', len(records), int(dur * 1000))
    commit_step(conn)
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
        work["_code"] = work["_code"].astype(object).where(work["_code"].notna(), None)   # NaN -> None
        has = work["_code"].notna()
        dup_mask = has & work.duplicated(subset=["_code"], keep="first")
        first_id = work[has & ~dup_mask].set_index("_code")["_id"].to_dict()
        for row in work[dup_mask].to_dict("records"):
            rekeyed.append((int(row["_id"]), int(first_id[row["_code"]]), row))
        work = work[~dup_mask]
    return {"unique": work, "bad_id": bad_id, "exact": n_exact, "same_id_rows": same_rows, "rekeyed": rekeyed}


def log_duplicates(d, run_id, src, tgt, id_col, tag, errors, log_rekeyed=True, log_bad_id=True):
    """Duplicates, repeated ids, re-keyed rows and footer/TOTAL lines are already handled (kept under a
    unique code, moved to alias maps, or dropped) - they are only counted in SILVER_AUDIT_LOG
    (ROWS_DUPLICATE_REMOVED / ROWS_REJECTED) and are NOT written to SILVER_ERROR_LOG."""
    return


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
                # repair only counted (st["dept_filled"]) - not written to SILVER_ERROR_LOG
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
            # repair only counted (st["dup_code_suffixed"]) - not written to SILVER_ERROR_LOG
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
FILL_ESTIMATED_BOND_VALUES = True      # False -> invalid / missing values are left NULL instead of being estimated
BOND_FINANCE_DEPT_ID = 3               # bonds belong to the Department of Finance
BOND_SERIES_BASE = "General Obligation County Improvement Bond"
BOND_BANKS = [("mellon", "Bank of New York Mellon"), ("bny", "Bank of New York Mellon"),
              ("bank of ny", "Bank of New York Mellon"), ("td bank", "TD Bank Municipal Trust"),
              ("us bank", "US Bank Trust National"), ("u.s. bank", "US Bank Trust National"),
              ("wells", "Wells Fargo Corporate Trust")]


def std_bond_code(v):
    """'bond mc 04921' / 'BOND_MC_4921' / 'BONDMC04921' / 'BOND-MC-4921' -> 'BOND-MC-04921'."""
    s = clean_text(v)
    if not s:
        return None
    m = re.findall(r"\d+", s)
    return f"{BOND_CODE_PREFIX}-{int(m[-1]):05d}" if m else re.sub(r"[\s_]+", "-", s).upper()


def std_bond_series(v):
    """'GO Bond Series 2022A' / 'G.O. County Improvement Bonds Series 2018A' ->
       'General Obligation County Improvement Bond Series 2022A'."""
    s = clean_text(v)
    if not s:
        return None
    m = re.search(r"(?:series\s*)?((?:19|20)\d{2})\s*[-]?\s*([A-Za-z])?\b", s, re.I)
    if not m:
        return s
    return f"{BOND_SERIES_BASE} Series {m.group(1)}{(m.group(2) or '').upper()}"


def std_bond_bank(v):
    s = clean_text(v)
    if not s:
        return None
    low = s.lower().replace("\u2019", "'")
    for key, name in BOND_BANKS:
        if key in low:
            return name
    return tidy_label(s)


def std_bond_rating(v):
    """-> "Moody's Aaa" | "S&P AAA" | "Fitch AAA" (agency + rating); bare 'Aaa' is Moody's notation."""
    s = clean_text(v)
    if not s:
        return None
    low = s.lower().replace("\u2019", "'")
    grade = std_rating(s)
    if "moody" in low:
        agency = "Moody's"
    elif "fitch" in low:
        agency = "Fitch"
    elif re.search(r"s\s*(&|and)\s*p|standard", low):
        agency = "S&P"
    elif re.fullmatch(r"\s*aaa\s*", s) and s.strip() == "Aaa":
        agency = "Moody's"
    else:
        return grade
    if agency == "Moody's" and grade:
        grade = {"AAA": "Aaa", "AA": "Aa", "A": "A", "BBB": "Baa", "BB": "Ba", "B": "B"}.get(grade, grade)
    return f"{agency} {grade}"


def _median(vals, default=None):
    vals = sorted(v for v in vals if v is not None)
    return vals[len(vals) // 2] if vals else default


def load_silver_county_bonds(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_FINANCIAL_MANAGEMENT_BONDS_DEBT", "SILVER_COUNTY_BONDS"
    print(f"\n[10/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)
    valid_depts = fetch_id_set(cur, "SILVER_DEPARTMENTS", "DEPT_ID")

    d = split_duplicates(df, "BOND_ID", "BOND_CODE", std_bond_code)
    errors, records, st = [], [], Counter()
    rejected = len(d["bad_id"])                     # rows without a numeric BOND_ID: counted only
    rows = d["unique"].to_dict("records")
    used_codes = {r["_code"] for r in rows if r["_code"]}

    # ---------- pass 1: parse + repair everything that can be repaired from the row itself ----------
    parsed = []
    for row in rows:
        bid = int(row["_id"])
        code = row["_code"]
        if not code:
            code = f"{BOND_CODE_PREFIX}-{bid:05d}"
            if code in used_codes:
                code = f"{code}-{bid}"
            used_codes.add(code)
            st["bond_code_generated"] += 1

        issue, c1, _ = parse_and_repair_date(row["ISSUANCE_DATE"])
        mature, c2, _ = parse_and_repair_date(row["MATURITY_DATE"], allow_future=True)
        count_date(st, "issuance", c1)
        count_date(st, "maturity", c2)
        if issue and mature and mature < issue:                    # transposed dates -> swap
            issue, mature = mature, issue
            st["dates_swapped"] += 1

        principal = to_number(row["ORIGINAL_PRINCIPAL_AMOUNT"])
        if principal is not None and principal < 0:                # sign / reversal entry error
            principal = abs(principal)
            st["principal_sign_fixed"] += 1
        if principal is not None and (principal == 0 or principal >= 1e16):
            principal = None

        coupon_raw = clean_text(row["COUPON_RATE_PCT"])
        coupon = to_number(coupon_raw)
        if coupon is not None:
            if coupon < 0:
                coupon = abs(coupon)
                st["coupon_sign_fixed"] += 1
            if "%" not in coupon_raw and 0 < coupon < 0.25:        # ratio 0.03798 -> 3.798 %
                coupon = round(coupon * 100, 4)
                st["coupon_fraction_scaled"] += 1
            if coupon == 0 or coupon > 25:
                coupon = None                                      # typo (e.g. 35.0): filled below

        service = to_number(row["ANNUAL_DEBT_SERVICE_AMOUNT"])
        if service is not None and service < 0:
            service = abs(service)
        if service is not None and (service == 0 or service >= 1e16):
            service = None
        parsed.append({"bid": bid, "code": code, "row": row, "issue": issue, "mature": mature,
                       "principal": principal, "coupon": coupon, "service": service})

    # ---------- reference statistics from the valid rows ----------
    med_coupon = _median([p["coupon"] for p in parsed], 3.65)
    terms = [(p["mature"] - p["issue"]).days for p in parsed if p["issue"] and p["mature"] and p["mature"] > p["issue"]]
    med_term_days = _median(terms, 5500)
    ratios = [(p["service"] / p["principal"], p["coupon"]) for p in parsed
              if p["service"] and p["principal"] and p["coupon"] and p["service"] <= p["principal"]]
    med_ratio = _median([r for r, _ in ratios], 0.087)
    r_min, r_max = (min(r for r, _ in ratios), max(r for r, _ in ratios)) if ratios else (0.07, 0.11)
    slope = intercept = None
    if len(ratios) > 50:
        n = len(ratios)
        mx, my = sum(c for _, c in ratios) / n, sum(r for r, _ in ratios) / n
        var = sum((c - mx) ** 2 for _, c in ratios)
        if var > 0:
            slope = sum((c - mx) * (r - my) for r, c in ratios) / var
            intercept = my - slope * mx

    def est_ratio(coupon):
        r = (intercept + slope * coupon) if (slope is not None and coupon) else med_ratio
        return min(max(r, r_min), r_max)

    # ---------- pass 2: fill what is still invalid / missing ----------
    for p in parsed:
        row, issue, mature = p["row"], p["issue"], p["mature"]
        principal, coupon, service = p["principal"], p["coupon"], p["service"]

        if issue and mature and mature <= issue:                   # same day: push maturity by the typical term
            mature = None
        if FILL_ESTIMATED_BOND_VALUES:
            if issue and not mature:
                mature = issue + timedelta(days=med_term_days)
                st["maturity_filled"] += 1
            elif mature and not issue:
                issue = mature - timedelta(days=med_term_days)
                st["issuance_filled"] += 1
            if coupon is None:
                coupon = round(med_coupon, 3)
                st["coupon_filled_median"] += 1
        elif issue and mature and mature <= issue:
            mature = None

        if principal is not None and service is not None and service > principal:      # cumulative keyed as annual
            service = None
            st["debt_service_cumulative_fixed"] += 1
        if FILL_ESTIMATED_BOND_VALUES:
            if service is None and principal is not None:
                service = principal * est_ratio(coupon)
                st["debt_service_estimated"] += 1
            elif principal is None and service is not None:
                principal = service / est_ratio(coupon)
                st["principal_estimated"] += 1

        dept = to_int(row["DEPT_ID"])
        dept = DEPT_REMAP.get(dept, dept)
        if dept is None or dept not in valid_depts:
            dept = BOND_FINANCE_DEPT_ID if BOND_FINANCE_DEPT_ID in valid_depts else None
            st["dept_set_to_finance"] += 1

        title = std_bond_series(row["SERIES_TITLE"])
        if title is None:
            title = BOND_SERIES_BASE
            st["series_title_filled"] += 1

        records.append([
            p["bid"], p["code"], title, issue, mature,
            None if principal is None else round(principal, 2), coupon,
            dept, None if service is None else round(service, 2),
            std_bond_bank(row["TRUSTEE_BANK"]), std_bond_rating(row["CREDIT_RATING"]),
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
SCHOOL_EMPLOYEE_MAX_ID = 5000          # HR master holds employee ids 1-5000
SCHOOL_CODE_PREFIX = "SCH-DAT"


def std_school_code(v):
    """'SCH DAT 01994' / 'sch_dat_1994' / 'SCHDAT01994' -> 'SCH-DAT-01994'."""
    s = clean_text(v)
    if not s:
        return None
    m = re.findall(r"\d+", s)
    return f"{SCHOOL_CODE_PREFIX}-{int(m[-1]):05d}" if m else re.sub(r"[\s_]+", "-", s).upper()


def std_school_year(v):
    """'24-25' / 'SY2023-24' / '2021/2022' / '2021' / '2021–22' -> '2021-2022' (start year decides)."""
    s = clean_text(v)
    if s is None:
        return None
    nums = re.findall(r"\d{4}|\d{2}", s)
    if not nums:
        return None
    y1 = int(nums[0])
    y1 = y1 if y1 >= 1000 else 2000 + y1
    return f"{y1}-{y1 + 1}" if 1990 <= y1 <= date.today().year + 1 else None


_SCHOOL_FIXES = [(r"\b(?:h\.?\s?s\.?|high\s+sch\.?)(?=\s*$|\s)", "High School"),
                 (r"\b(?:m\.?\s?s\.?|middle\s+sch\.?)(?=\s*$|\s)", "Middle School"),
                 (r"\b(?:e\.?\s?s\.?|elem\.?|elementary\s+sch\.?)(?=\s*$|\s)", "Elementary School"),
                 (r"\bvoc(?:ational)?[\s.\-]*tech(?:nical)?\.?(?=\s)", "Vocational Technical"),
                 (r"\bsch\.(?=\s|$)", "School")]


def std_school_name(v):
    s = clean_text(v)
    if not s:
        return None
    s = re.sub(r"\s+", " ", s.replace("_", " "))
    for pat, rep in _SCHOOL_FIXES:
        s = re.sub(pat, rep, s, flags=re.I)
    s = re.sub(r"(?i)\b(school)\s+school\b", r"\1", s)
    s = re.sub(r"(?i)\bacad\.?(?=\s|$)", "Academy", s)
    s = tidy_label(s)
    return re.sub(r"\s+", " ", s).strip()


def school_type(name):
    low = (name or "").lower()
    for key, label in (("vocational", "Vocational"), ("high", "High"), ("middle", "Middle"), ("elementary", "Elementary")):
        if key in low:
            return label
    return "Other"


_DISTRICT_SUFFIX = re.compile(r"(?i)\s*\b(public\s+school\s+district|pub\.?\s*sch\.?\s*dist\.?|school\s+district|"
                              r"board\s+of\s+education|psd|b\.?o\.?e\.?)\s*$")


def district_base(v):
    s = clean_text(v)
    return _DISTRICT_SUFFIX.sub("", s).strip() if s else None


def rescale(v, lo, hi):
    """Unit / decimal slips: multiply or divide by powers of ten until the value falls inside [lo, hi]."""
    if v is None or v <= 0:
        return None
    if lo <= v <= hi:
        return v
    for k in (-1, 1, -2, 2, -3, 3, -4, 4):
        w = v * (10 ** k)
        if lo <= w <= hi:
            return w
    return None


def load_silver_schools_metrics(conn, run_id, batch_id):
    t0, start_dt, cur = time.time(), datetime.now(), conn.cursor()
    src, tgt = "BRZ_SCHOOLS_SUPERINTENDENT_METRICS", "SILVER_SCHOOLS_METRICS"
    print(f"\n[11/11] Processing {src} -> {tgt}...")
    df = read_bronze(conn, src)
    rows_read = len(df)

    # Same code under a different RECORD_ID is a separate transaction record -> KEPT (no code-based dedupe).
    # Only exact duplicate rows (same RECORD_ID, same values = batch re-run) are dropped: they cannot be stored twice (PK).
    # EVERY bronze row is loaded. A repeated RECORD_ID (batch re-run / exact duplicate) cannot be stored twice
    # (primary key), so the 2nd, 3rd ... copy gets a NEW RECORD_ID (max id + 1, +2 ...); all its values stay the same.
    work = df.copy()
    work["_id"] = work["RECORD_ID"].map(to_int)
    bad_ids = work[work["_id"].isna()]
    work = work[work["_id"].notna()].sort_values("_id", kind="stable").copy()
    dup_mask = work.duplicated(subset=["_id"], keep="first")
    next_id = int(work["_id"].max()) + 1 if len(work) else 1
    new_ids = list(range(next_id, next_id + int(dup_mask.sum())))
    work["_id"] = work["_id"].astype(object)
    work.loc[dup_mask, "_id"] = new_ids
    work["_code"] = work["RECORD_CODE"].map(std_school_code)
    work["_code"] = work["_code"].astype(object).where(work["_code"].notna(), None)
    d = {"unique": work, "bad_id": bad_ids, "exact": 0, "same_id_rows": work.iloc[0:0], "rekeyed": []}
    rekeyed_ids = int(dup_mask.sum())
    errors, records, st = [], [], Counter()
    rejected = len(d["bad_id"])                     # rows without a numeric RECORD_ID: counted only
    rows = d["unique"].to_dict("records")
    used_codes = {r["_code"] for r in rows if r["_code"]}

    # canonical district display name per town: the most common 'X Public School District' spelling
    base_by_key = defaultdict(Counter)
    for r in rows:
        b = district_base(r["DISTRICT_NAME"])
        if b:
            full = bool(re.search(r"(?i)public\s+school\s+district\s*$", clean_text(r["DISTRICT_NAME"]) or ""))
            base_by_key[std_municipality(b) or b.lower()][tidy_label(b)] += 2 if full else 1

    def district_for(raw, muni):
        b = district_base(raw)
        key = (std_municipality(b) if b else None) or (b.lower() if b else None)
        if key is None and muni and muni != NOT_DEFINED:
            key = muni
        if key is None:
            return None
        name = base_by_key[key].most_common(1)[0][0] if base_by_key.get(key) else (tidy_label(b) if b else key)
        return f"{name} Public School District"

    # ---------- pass 1: standardise text, parse numbers, fix unit slips ----------
    parsed = []
    for row in rows:
        rid = int(row["_id"])
        code = row["_code"]
        if not code:
            code = f"{SCHOOL_CODE_PREFIX}-{rid:05d}"
            if code in used_codes:
                code = f"{code}-{rid}"
            used_codes.add(code)
            st["record_code_generated"] += 1
        school = std_school_name(row["SCHOOL_NAME"])
        muni = resolve_municipality(row["MUNICIPALITY"], None, row["DISTRICT_NAME"], school)
        if muni == NOT_DEFINED:
            muni = std_municipality(district_base(row["DISTRICT_NAME"])) or NOT_DEFINED
        district = district_for(row["DISTRICT_NAME"], muni if muni != NOT_DEFINED else None)
        if school is None and muni != NOT_DEFINED:
            school = f"{muni} School"
            st["school_name_filled"] += 1

        enroll = to_number(row["STUDENT_ENROLLMENT"], approx=True)
        if enroll is not None and not (0 < enroll <= 20000):
            enroll = None

        grad = to_number(row["GRADUATION_RATE_PCT"])
        if grad is not None and 0 < grad <= 1:                      # 0.923 -> 92.3
            grad *= 100
            st["graduation_fraction_scaled"] += 1
        graduation_invalid = grad is not None and not (0 <= grad <= 100)
        if graduation_invalid:
            grad = None

        parsed.append({"rid": rid, "code": code, "row": row, "school": school, "district": district, "muni": muni,
                       "type": school_type(school), "year": std_school_year(row["ACADEMIC_YEAR"]), "enroll": enroll,
                       "aid": to_number(row["STATE_AID_ALLOCATION"]), "grad": grad, "grad_invalid": graduation_invalid,
                       "ppe": to_number(row["PER_PUPIL_EXPENDITURE"]), "emp": to_int(row["EMPLOYEE_ID"])})

    # ---------- reference statistics (medians of the plausible values) ----------
    def med(vals):
        vals = sorted(v for v in vals if v is not None)
        return vals[len(vals) // 2] if vals else None

    aid_ref = med([p["aid"] for p in parsed if p["aid"] and 1e5 < p["aid"] < 5e7]) or 9.7e6
    ppe_ref = med([p["ppe"] for p in parsed if p["ppe"] and 5e3 < p["ppe"] < 5e4]) or 2e4
    for p in parsed:                                                  # decimal / unit slips (x10, x100, /100 ...)
        if p["aid"] is not None:
            fixed = rescale(p["aid"], aid_ref / 6, aid_ref * 2.5)
            if fixed is not None and fixed != p["aid"]:
                st["state_aid_rescaled"] += 1
            p["aid"] = fixed if fixed is not None and p["aid"] > 0 else None
        if p["ppe"] is not None:
            fixed = rescale(p["ppe"], ppe_ref / 3, ppe_ref * 2)
            if fixed is not None and fixed != p["ppe"]:
                st["per_pupil_rescaled"] += 1
            p["ppe"] = fixed

    def group_median(field, key):
        g = defaultdict(list)
        for p in parsed:
            if p[field] is not None:
                g[p[key]].append(p[field])
        return {k: med(v) for k, v in g.items()}

    meds = {f: {"school": group_median(f, "school"), "type": group_median(f, "type"),
                "all": med([p[f] for p in parsed])} for f in ("enroll", "aid", "grad", "ppe")}

    def fill(p, field, counter):
        if p[field] is not None:
            return p[field]
        v = meds[field]["school"].get(p["school"])
        if v is None:
            v = meds[field]["type"].get(p["type"], meds[field]["all"])
        if v is not None:
            st[counter] += 1
        return v

    emp_counts = Counter(p["emp"] for p in parsed if p["emp"] and 1 <= p["emp"] <= SCHOOL_EMPLOYEE_MAX_ID)
    emp_default = emp_counts.most_common(1)[0][0] if emp_counts else None

    # budget line code: one canonical spelling per token sequence (most common raw spelling wins)
    def budget_key(v):
        s = clean_text(v)
        return tuple(t for t in re.split(r"[\s_\-]+", s.upper()) if t) if s else None
    spell = defaultdict(Counter)
    for p in parsed:
        raw = clean_text(p["row"]["BUDGET_LINE_CODE"])
        if raw:
            spell[budget_key(raw)][raw if raw == raw.upper() else raw.upper()] += 1
    all_budget = Counter()
    for k, c in spell.items():
        all_budget[c.most_common(1)[0][0]] += sum(c.values())
    budget_default = all_budget.most_common(1)[0][0] if all_budget else None

    # ---------- pass 2: fill everything that is invalid / missing ----------
    for p in parsed:
        row = p["row"]
        enroll = fill(p, "enroll", "enrollment_filled")
        aid = fill(p, "aid", "state_aid_filled")
        ppe = fill(p, "ppe", "per_pupil_filled")
        grad = fill(p, "grad", "graduation_filled")
        emp = p["emp"]
        if emp is None or not (1 <= emp <= SCHOOL_EMPLOYEE_MAX_ID):          # sentinel 0/-1/9999 or orphan id
            emp = emp_default
            st["employee_id_filled"] += 1
        bk = budget_key(row["BUDGET_LINE_CODE"])
        budget = spell[bk].most_common(1)[0][0] if bk else budget_default
        if not bk:
            st["budget_line_filled"] += 1
        if not p["year"]:
            st["academic_year_unparsed"] += 1

        records.append([
            p["rid"], p["code"], p["district"], p["school"], p["muni"], p["year"],
            None if enroll is None else int(round(enroll)),
            None if aid is None else round(aid, 2), budget,
            None if grad is None else round(min(max(grad, 0), 100), 2),
            None if ppe is None else round(ppe, 2), emp,
            batch_id, src, date.today(), None])

    sql = make_insert(tgt, "RECORD_ID, RECORD_CODE, DISTRICT_NAME, SCHOOL_NAME, MUNICIPALITY, ACADEMIC_YEAR, "
                           "STUDENT_ENROLLMENT, STATE_AID_ALLOCATION, BUDGET_LINE_CODE, GRADUATION_RATE_PCT, "
                           "PER_PUPIL_EXPENDITURE, EMPLOYEE_ID, SLV_BATCH_ID, SLV_SOURCE_TABLE, SLV_LOAD_DATE, "
                           "SLV_UPDATED_DATE")
    summaries = [("DQ_REPAIR_SUMMARY", fmt_stats(st)),
                 ("DUPLICATE_SUMMARY", f"exact duplicates removed={d['exact']}, same-id conflicts={len(d['same_id_rows'])}, "
                                       f"all rows kept; repeated RECORD_IDs given new ids={rekeyed_ids}")]
    dur = finish_load(conn, cur, run_id, 11, src, tgt, t0, start_dt, rows_read, records, errors, sql,
                      dup_count(d), rejected, summaries)
    print(f"  Loaded {len(records)} rows into {tgt} ({rekeyed_ids} repeated RECORD_IDs re-keyed, {fmt_stats(st)}, elapsed: {dur}s)")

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
        ensure_level2_tables(conn, recreate="--recreate-tables" in sys.argv)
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
        conn.commit()                       # single commit for the whole run (see ATOMIC_RUN)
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
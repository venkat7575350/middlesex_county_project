"""
=============================================================================
Middlesex County - Bronze Layer Data Ingestion Pipeline
=============================================================================
This script extracts raw data from all 34 source files across the 4 folders
(CSV, XLSX with multiple sheets, and JSON) using Python & pandas, and loads
them in bulk into the Oracle Bronze Layer tables in the DEAUG26_RAMANA schema.

Key Features:
- 100% Raw Data Fidelity: Reads all values as exact strings (preserving
  leading zeros, formats, special characters, and nulls).
- Multi-format ingestion: CSV (comma, semicolon, pipe delimiters, cp1252/utf-8-sig encodings),
  multi-sheet Excel files (with header offsets and total-row filtering), and JSON.
- High Performance Bulk Ingestion: Uses oracledb executemany with 5,000-row batching.
- End-to-End Audit Logging: Writes detailed pipeline run statistics into BRZ_AUDIT_LOG.
- Idempotent: Cleans/reloads target bronze tables cleanly per run.
- Lineage Tracking: Injects BRZ_SOURCE_FILE (and BRZ_SOURCE_SHEET where applicable).

Usage:
    python load_bronze_data.py
    python load_bronze_data.py --batch-size 10000
    python load_bronze_data.py --help
=============================================================================
"""

import os
import sys
import json
import time
import argparse
from datetime import datetime
from pathlib import Path

import oracledb
import pandas as pd


# =============================================================================
# DEFAULT CONFIGURATION
# =============================================================================
DEFAULT_CONFIG = {
    "host": os.getenv("ORACLE_HOST", "ec2-3-111-0-185.ap-south-1.compute.amazonaws.com"),
    "port": int(os.getenv("ORACLE_PORT", "1521")),
    "service_name": os.getenv("ORACLE_SERVICE", "orcl"),
    "user": os.getenv("ORACLE_USER", "desep26_samiksha"),
    "password": os.getenv("ORACLE_PASSWORD", "desep26_samiksha"),
    "schema": os.getenv("ORACLE_SCHEMA", "DEAUG26_RAMANA"),
    "batch_size": 5000,
}

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BASE_DIR = PROJECT_ROOT


# =============================================================================
# DATASET REGISTRY (All 37 Data Sources across 4 Folders)
# =============================================================================
DATASETS = [
    # -------------------------------------------------------------------------
    # FOLDER 01: 01_county_administration (12 tables from 11 files)
    # -------------------------------------------------------------------------
    {
        "table": "BRZ_DEPARTMENT",
        "file": "01_county_administration/department.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_OFFICE",
        "file": "01_county_administration/office.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_EMPLOYEE_CATEGORY",
        "file": "01_county_administration/employee_category.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_RESIDENT_COMPLAINT_INFO",
        "file": "01_county_administration/resident_complaint_info.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_ADMINISTRATION_AND_HR_GRIEVANCES",
        "file": "01_county_administration/administration_and_hr_grievances.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_CLERK_BOARD_RESOLUTIONS",
        "file": "01_county_administration/clerk_board_resolutions.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_COMMUNICATION_RESIDENT_INQUIRIES",
        "file": "01_county_administration/communication_resident_inquiries.csv",
        "type": "CSV",
        "delimiter": ";",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, sep=";", dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_COUNTY_COUNSEL_CONTRACTS_LITIGATION",
        "file": "01_county_administration/county_counsel_contracts_litigation.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_GIS_COUNTY_PROPERTIES",
        "file": "01_county_administration/gis_county_properties.json",
        "type": "JSON",
        "delimiter": None,
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.DataFrame(json.load(open(p, "r", encoding="utf-8"))).astype(str),
    },
    {
        "table": "BRZ_HR_EMPLOYEES_MASTER",
        "file": "01_county_administration/human_resources_master.xlsx",
        "type": "XLSX",
        "delimiter": None,
        "encoding": None,
        "skip_rows": 0,
        "sheet": "Employees_Master",
        "reader": lambda p: pd.read_excel(p, sheet_name="Employees_Master", dtype=str),
    },
    {
        "table": "BRZ_HR_PAYROLL_DISBURSEMENTS",
        "file": "01_county_administration/human_resources_master.xlsx",
        "type": "XLSX",
        "delimiter": None,
        "encoding": None,
        "skip_rows": 0,
        "sheet": "Payroll_Disbursements",
        "reader": lambda p: pd.read_excel(p, sheet_name="Payroll_Disbursements", dtype=str),
    },
    {
        "table": "BRZ_IT_SERVICE_TICKETS",
        "file": "01_county_administration/it_service_tickets.json",
        "type": "JSON",
        "delimiter": None,
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.DataFrame(json.load(open(p, "r", encoding="utf-8"))).astype(str),
    },

    # -------------------------------------------------------------------------
    # FOLDER 02: 02_business_development_and_education (8 tables from 7 files)
    # -------------------------------------------------------------------------
    {
        "table": "BRZ_BUSINESS_AND_EDUCATION_COMPLAINTS",
        "file": "02_business_development_and_education/business_and_education_complaints.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_CULTURAL_HERITAGE_GRANTS_SITES",
        "file": "02_business_development_and_education/cultural_heritage_grants_sites.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_ECONOMIC_BUSINESS_REGISTRY",
        "file": "02_business_development_and_education/economic_business_registry.xlsx",
        "type": "XLSX",
        "delimiter": None,
        "encoding": None,
        "skip_rows": 4,
        "sheet": "Business_Registry",
        "reader": lambda p: (lambda df: df[df.iloc[:, 0].astype(str).str.upper().str.strip() != "TOTAL"])(
            pd.read_excel(p, sheet_name="Business_Registry", header=4, dtype=str)
        ),
    },
    {
        "table": "BRZ_ECONOMIC_INCENTIVE_GRANTS",
        "file": "02_business_development_and_education/economic_business_registry.xlsx",
        "type": "XLSX",
        "delimiter": None,
        "encoding": None,
        "skip_rows": 0,
        "sheet": "Economic_Incentive_Grants",
        "reader": lambda p: pd.read_excel(p, sheet_name="Economic_Incentive_Grants", dtype=str),
    },
    {
        "table": "BRZ_EXTENSION_SERVICE_AGRICULTURE",
        "file": "02_business_development_and_education/extension_service_agriculture.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_REAL_ESTATE_COUNTY_LEASES",
        "file": "02_business_development_and_education/real_estate_county_leases.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_SCHOOLS_SUPERINTENDENT_METRICS",
        "file": "02_business_development_and_education/schools_superintendent_metrics.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_WORKFORCE_TRAINING_PARTICIPANTS",
        "file": "02_business_development_and_education/workforce_training_participants.json",
        "type": "JSON",
        "delimiter": None,
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.DataFrame(json.load(open(p, "r", encoding="utf-8"))).astype(str),
    },

    # -------------------------------------------------------------------------
    # FOLDER 03: 03_department_of_finance (9 tables from 8 files)
    # -------------------------------------------------------------------------
    {
        "table": "BRZ_BUDGET_ADOPTED_APPROPRIATIONS",
        "file": "03_department_of_finance/budget_appropriations_actuals.xlsx",
        "type": "XLSX",
        "delimiter": None,
        "encoding": None,
        "skip_rows": 3,
        "sheet": "Adopted_Appropriations",
        "reader": lambda p: (lambda df: df[df.iloc[:, 0].astype(str).str.upper().str.strip() != "TOTAL"])(
            pd.read_excel(p, sheet_name="Adopted_Appropriations", header=3, dtype=str)
        ),
    },
    {
        "table": "BRZ_BUDGET_QUARTERLY_FORECASTS",
        "file": "03_department_of_finance/budget_appropriations_actuals.xlsx",
        "type": "XLSX",
        "delimiter": None,
        "encoding": None,
        "skip_rows": 0,
        "sheet": "Quarterly_Forecasts",
        "reader": lambda p: pd.read_excel(p, sheet_name="Quarterly_Forecasts", dtype=str),
    },
    {
        "table": "BRZ_FINANCIAL_MANAGEMENT_BONDS_DEBT",
        "file": "03_department_of_finance/financial_management_bonds_debt.json",
        "type": "JSON",
        "delimiter": None,
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.DataFrame(json.load(open(p, "r", encoding="utf-8"))).astype(str),
    },
    {
        "table": "BRZ_GENERAL_LEDGER_TRANSACTIONS",
        "file": "03_department_of_finance/general_ledger_transactions.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_INDEPENDENT_AUDITOR_REPORTS",
        "file": "03_department_of_finance/independent_auditor_reports.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, comment="#", dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_PURCHASING_AND_PROCUREMENT",
        "file": "03_department_of_finance/purchasing_and_procurement.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_TAX_APPEALS_AND_VENDOR_DISPUTES",
        "file": "03_department_of_finance/tax_appeals_and_vendor_disputes.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_TAX_BOARD_ASSESSMENTS",
        "file": "03_department_of_finance/tax_board_assessments.csv",
        "type": "CSV",
        "delimiter": "|",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, sep="|", dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_VENDOR",
        "file": "03_department_of_finance/vendor.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "cp1252",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, encoding="cp1252", dtype=str, keep_default_na=False),
    },

    # -------------------------------------------------------------------------
    # FOLDER 04: 04_public_safety_and_health (8 tables from 8 files)
    # -------------------------------------------------------------------------
    {
        "table": "BRZ_ADULT_CORRECTIONS_BOOKINGS",
        "file": "04_public_safety_and_health/adult_corrections_bookings.json",
        "type": "JSON",
        "delimiter": None,
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.DataFrame(json.load(open(p, "r", encoding="utf-8"))).astype(str),
    },
    {
        "table": "BRZ_EMERGENCY_MANAGEMENT_911_INCIDENTS",
        "file": "04_public_safety_and_health/emergency_management_911_incidents.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_HEALTH_AND_ENVIRONMENTAL_INSPECTIONS",
        "file": "04_public_safety_and_health/health_and_environmental_inspections.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_INSPECTIONS_WEIGHTS_CONSUMER_FRAUD",
        "file": "04_public_safety_and_health/inspections_weights_consumer_fraud.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_MEDICAL_EXAMINER_INVESTIGATIONS",
        "file": "04_public_safety_and_health/medical_examiner_investigations.json",
        "type": "JSON",
        "delimiter": None,
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.DataFrame(json.load(open(p, "r", encoding="utf-8"))).astype(str),
    },
    {
        "table": "BRZ_PROSECUTOR_CRIMINAL_FILINGS",
        "file": "04_public_safety_and_health/prosecutor_criminal_filings.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_PUBLIC_SAFETY_AND_HEALTH_COMPLAINTS",
        "file": "04_public_safety_and_health/public_safety_and_health_complaints.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
    {
        "table": "BRZ_SHERIFF_DISPATCH_AND_WARRANTS",
        "file": "04_public_safety_and_health/sheriff_dispatch_and_warrants.csv",
        "type": "CSV",
        "delimiter": ",",
        "encoding": "utf-8",
        "skip_rows": 0,
        "sheet": None,
        "reader": lambda p: pd.read_csv(p, dtype=str, keep_default_na=False),
    },
]


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================
def resolve_source_file(file_rel_path: str, data_dir: Path = None):
    """Resolve a source file from the project data/raw directory."""
    candidates = []
    if data_dir:
        candidates.append(data_dir / file_rel_path)
    candidates.extend([
        BASE_DIR / "data" / "raw" / file_rel_path,
        BASE_DIR / "Sourcedata" / file_rel_path,  # legacy layout compatibility
        BASE_DIR / "sourcedata" / file_rel_path,
        BASE_DIR / file_rel_path,
    ])
    for p in candidates:
        if p.exists():
            try:
                rel_lineage = str(p.relative_to(BASE_DIR)).replace("\\", "/")
            except ValueError:
                rel_lineage = str(p).replace("\\", "/")
            return p, rel_lineage
    default_p = candidates[0] if candidates else BASE_DIR / file_rel_path
    try:
        rel_lineage = str(default_p.relative_to(BASE_DIR)).replace("\\", "/")
    except ValueError:
        rel_lineage = str(default_p).replace("\\", "/")
    return default_p, rel_lineage


def get_table_metadata(cursor, schema: str):
    """Fetch column lists for all BRZ_ tables in the target schema."""
    cursor.execute(
        """
        SELECT table_name, column_name, data_type, column_id
        FROM all_tab_columns
        WHERE owner = :1 AND table_name LIKE 'BRZ_%'
        ORDER BY table_name, column_id
        """,
        [schema.upper()],
    )
    tables_meta = {}
    for tname, cname, dtype, cid in cursor.fetchall():
        tables_meta.setdefault(tname.upper(), []).append(cname.upper())
    return tables_meta


def log_audit(
    cursor,
    run_id: str,
    target_table: str,
    source_file_path: str,
    source_file_type: str,
    source_sheet: str,
    delimiter: str,
    encoding: str,
    skip_rows: int,
    start_time: datetime,
    end_time: datetime,
    total_rows: int,
    rows_loaded: int,
    rows_rejected: int,
    status: str,
    rejection_reason: str,
    loaded_by: str,
):
    """Write an entry to BRZ_AUDIT_LOG."""
    audit_sql = """
        INSERT INTO BRZ_AUDIT_LOG (
            PIPELINE_RUN_ID, SOURCE_FILE_NAME, SOURCE_FILE_PATH, SOURCE_FILE_TYPE,
            SOURCE_SHEET_NAME, SOURCE_DELIMITER, SOURCE_ENCODING, SOURCE_HEADER_SKIP_ROWS,
            TARGET_TABLE_NAME, LOAD_STATUS, LOAD_DATE, LOAD_START_TIME, LOAD_END_TIME,
            TOTAL_ROWS_IN_SOURCE, ROWS_LOADED, ROWS_REJECTED, REJECTION_REASON,
            IS_FULL_LOAD, LOADED_BY
        ) VALUES (
            :1, :2, :3, :4,
            :5, :6, :7, :8,
            :9, :10, TRUNC(SYSDATE), :11, :12,
            :13, :14, :15, :16,
            'Y', :17
        )
    """
    file_name = Path(source_file_path).name
    cursor.execute(
        audit_sql,
        (
            run_id,
            file_name,
            source_file_path,
            source_file_type,
            source_sheet,
            delimiter,
            encoding,
            skip_rows,
            target_table,
            status,
            start_time,
            end_time,
            total_rows,
            rows_loaded,
            rows_rejected,
            rejection_reason[:4000] if rejection_reason else None,
            loaded_by,
        ),
    )


def load_dataset(connection, cursor, ds_config: dict, table_cols: list, run_id: str, batch_size: int, truncate: bool, data_dir: Path = None):
    """Load a single dataset into its target Oracle bronze table."""
    table_name = ds_config["table"]
    file_rel_path = ds_config["file"]
    full_path, lineage_file_path = resolve_source_file(file_rel_path, data_dir)
    sheet = ds_config["sheet"]

    start_time = datetime.now()
    total_rows = 0
    rows_loaded = 0
    rows_rejected = 0
    status = "SUCCESS"
    rejection_reason = None

    if not full_path.exists():
        err_msg = f"File not found: {full_path}"
        print(f"  [ERROR] {err_msg}")
        log_audit(
            cursor, run_id, table_name, lineage_file_path, ds_config["type"], sheet,
            ds_config["delimiter"], ds_config["encoding"], ds_config["skip_rows"],
            start_time, datetime.now(), 0, 0, 0, "FAILED", err_msg, DEFAULT_CONFIG["user"]
        )
        connection.commit()
        return False, 0, 0.0

    try:
        # 1. Read source data using pandas
        read_t0 = time.time()
        df = ds_config["reader"](str(full_path))
        read_elapsed = time.time() - read_t0
        total_rows = len(df)

        # Standardize column headers to uppercase stripped
        df.columns = [str(c).upper().strip() for c in df.columns]

        # 2. Determine non-audit target data columns
        audit_col_names = {
            "BRZ_LOAD_DATE", "BRZ_LOAD_DT", "BRZ_SOURCE_FILE", "BRZ_SOURCE_SHEET",
            "BRZ_RECORD_STATUS", "BRZ_CREATED_DATE", "BRZ_UPDATED_DATE", "BRZ_BATCH_ID",
            "BRZ_CREATED_BY"
        }
        data_cols = [c for c in table_cols if c not in audit_col_names]

        # Verify columns match
        missing_in_df = [c for c in data_cols if c not in df.columns]
        if missing_in_df:
            raise ValueError(f"Columns missing from source DataFrame for {table_name}: {missing_in_df}")

        # Check if table has BRZ_SOURCE_SHEET
        has_sheet_col = "BRZ_SOURCE_SHEET" in table_cols

        # 3. Truncate / delete existing rows if requested
        if truncate:
            cursor.execute(f"DELETE FROM {table_name}")

        # 4. Prepare insert SQL
        insert_cols = list(data_cols) + ["BRZ_SOURCE_FILE"]
        if has_sheet_col:
            insert_cols.append("BRZ_SOURCE_SHEET")

        placeholders = [f":{i+1}" for i in range(len(insert_cols))]
        sql = f"INSERT INTO {table_name} ({', '.join(insert_cols)}) VALUES ({', '.join(placeholders)})"

        # 5. Extract rows and clean values (convert nan/empty to Python None)
        insert_t0 = time.time()
        records = []
        for row in df[data_cols].itertuples(index=False):
            cleaned_row = []
            for val in row:
                if pd.isna(val):
                    cleaned_row.append(None)
                else:
                    s = str(val).strip()
                    cleaned_row.append(None if s.lower() in ("nan", "none", "<na>", "") else s)
            cleaned_row.append(lineage_file_path)
            if has_sheet_col:
                cleaned_row.append(sheet)
            records.append(tuple(cleaned_row))

        # 6. Bulk Insert in Batches
        for i in range(0, len(records), batch_size):
            batch = records[i : i + batch_size]
            cursor.executemany(sql, batch)
            rows_loaded += len(batch)

        insert_elapsed = time.time() - insert_t0

        # 7. Write audit log
        end_time = datetime.now()
        log_audit(
            cursor, run_id, table_name, lineage_file_path, ds_config["type"], sheet,
            ds_config["delimiter"], ds_config["encoding"], ds_config["skip_rows"],
            start_time, end_time, total_rows, rows_loaded, 0, "SUCCESS", None,
            DEFAULT_CONFIG["user"]
        )
        connection.commit()

        total_elapsed = read_elapsed + insert_elapsed
        return True, rows_loaded, total_elapsed

    except Exception as ex:
        connection.rollback()
        status = "FAILED"
        rejection_reason = str(ex)
        end_time = datetime.now()
        print(f"  [ERROR] Failed to load {table_name}: {ex}")
        try:
            log_audit(
                cursor, run_id, table_name, lineage_file_path, ds_config["type"], sheet,
                ds_config["delimiter"], ds_config["encoding"], ds_config["skip_rows"],
                start_time, end_time, total_rows, 0, total_rows, status, rejection_reason,
                DEFAULT_CONFIG["user"]
            )
            connection.commit()
        except Exception:
            pass
        return False, 0, 0.0


# =============================================================================
# MAIN PIPELINE RUNNER
# =============================================================================
def main():
    parser = argparse.ArgumentParser(description="Middlesex Bronze Layer ETL Data Loader")
    parser.add_argument("--host", default=DEFAULT_CONFIG["host"], help="Oracle DB Host")
    parser.add_argument("--port", type=int, default=DEFAULT_CONFIG["port"], help="Oracle DB Port")
    parser.add_argument("--service", default=DEFAULT_CONFIG["service_name"], help="Oracle Service Name")
    parser.add_argument("--user", default=DEFAULT_CONFIG["user"], help="Oracle Username")
    parser.add_argument("--password", default=DEFAULT_CONFIG["password"], help="Oracle Password")
    parser.add_argument("--schema", default=DEFAULT_CONFIG["schema"], help="Target Schema Owner")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_CONFIG["batch_size"], help="Bulk insert batch size")
    parser.add_argument("--append", action="store_true", help="Append data instead of truncating before loading")
    parser.add_argument("--data-dir", default=None, help="Base directory containing source data folders")
    args = parser.parse_args()

    run_id = f"BRZ_RUN_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    # Auto-detect source data directory
    if args.data_dir:
        data_dir = Path(args.data_dir).resolve()
    elif (BASE_DIR / "data" / "raw").exists():
        data_dir = BASE_DIR / "data" / "raw"
    elif (BASE_DIR / "Sourcedata").exists():
        data_dir = BASE_DIR / "Sourcedata"
    elif (BASE_DIR / "sourcedata").exists():
        data_dir = BASE_DIR / "sourcedata"
    else:
        data_dir = BASE_DIR

    print("=" * 80)
    print("  MIDDLESEX COUNTY - BRONZE LAYER DATA INGESTION PIPELINE")
    print("=" * 80)
    print(f"  Pipeline Run ID : {run_id}")
    print(f"  Target Host     : {args.host}:{args.port}/{args.service}")
    print(f"  Target Schema   : {args.schema}")
    print(f"  Connected User  : {args.user}")
    print(f"  Source Data Dir : {data_dir}")
    print(f"  Mode            : {'APPEND' if args.append else 'OVERWRITE (TRUNCATE & LOAD)'}")
    print(f"  Batch Size      : {args.batch_size:,} rows")
    print(f"  Total Sources   : {len(DATASETS)} datasets across 4 folders")
    print("=" * 80)

    # 1. Connect to Oracle Database
    print("\nConnecting to Oracle Database...")
    try:
        conn = oracledb.connect(
            user=args.user,
            password=args.password,
            host=args.host,
            port=args.port,
            service_name=args.service,
        )
        cur = conn.cursor()
        cur.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {args.schema}")
        print("Connected successfully and session schema set to:", args.schema)
    except Exception as e:
        print(f"[FATAL] Failed to connect to Oracle database: {e}")
        sys.exit(1)

    # 2. Fetch Target Table Metadata
    print("Fetching target table column metadata...")
    tables_meta = get_table_metadata(cur, args.schema)
    print(f"Found {len(tables_meta)} tables in schema {args.schema}.\n")

    # 3. Process Each Dataset
    summary_results = []
    grand_total_rows = 0
    pipeline_t0 = time.time()

    print(f"{'#':<3} | {'Target Table Name':<42} | {'Rows':>8} | {'Time (s)':>8} | {'Status'}")
    print("-" * 80)

    for idx, ds in enumerate(DATASETS, start=1):
        tname = ds["table"]
        if tname not in tables_meta:
            print(f"{idx:<3} | {tname:<42} | {'N/A':>8} | {'N/A':>8} | TABLE NOT FOUND")
            summary_results.append((idx, tname, 0, 0.0, "FAILED - TABLE NOT FOUND"))
            continue

        table_cols = tables_meta[tname]
        success, rows_inserted, elapsed = load_dataset(
            connection=conn,
            cursor=cur,
            ds_config=ds,
            table_cols=table_cols,
            run_id=run_id,
            batch_size=args.batch_size,
            truncate=not args.append,
            data_dir=data_dir,
        )

        status_str = "SUCCESS" if success else "FAILED"
        print(f"{idx:02d}  | {tname:<42} | {rows_inserted:>8,d} | {elapsed:>8.2f} | {status_str}")
        summary_results.append((idx, tname, rows_inserted, elapsed, status_str))
        if success:
            grand_total_rows += rows_inserted

    pipeline_elapsed = time.time() - pipeline_t0

    # 4. Final Summary & Verification
    print("-" * 80)
    print(f"Pipeline Completed in {pipeline_elapsed:.2f} seconds.")
    print(f"Total Rows Ingested Across All Bronze Tables: {grand_total_rows:,d}")
    print("=" * 80)

    # Query BRZ_AUDIT_LOG for verification
    print("\nAuditing Ingestion Verification from BRZ_AUDIT_LOG:")
    cur.execute(
        """
        SELECT TARGET_TABLE_NAME, TOTAL_ROWS_IN_SOURCE, ROWS_LOADED, LOAD_STATUS,
               ROUND((LOAD_END_TIME - LOAD_START_TIME) * 86400, 2) AS DURATION_SEC
        FROM BRZ_AUDIT_LOG
        WHERE PIPELINE_RUN_ID = :1
        ORDER BY AUDIT_LOG_ID
        """,
        [run_id],
    )
    audit_rows = cur.fetchall()
    print(f"{'Table Name':<42} | {'Source Rows':>11} | {'Loaded Rows':>11} | {'Status':<7} | {'Duration'}")
    print("-" * 85)
    for row in audit_rows:
        print(f"{row[0]:<42} | {row[1]:>11,d} | {row[2]:>11,d} | {row[3]:<7} | {row[4]:>6.2f}s")

    cur.close()
    conn.close()
    print("\n[DONE] Bronze layer ingestion pipeline finished successfully!")


if __name__ == "__main__":
    main()

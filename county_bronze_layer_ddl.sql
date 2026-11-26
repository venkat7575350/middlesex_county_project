-- ============================================================
-- BRONZE LAYER - Oracle DB DDL
-- Source: Middlesex County Data v3.1
-- All source columns: VARCHAR2(4000)
-- Audit columns appended to every table
-- Generated: 2026-11-24
-- ============================================================

-- ============================================================
-- AUDIT TABLE: Source-to-Bronze lineage / audit log
-- ============================================================
CREATE TABLE BRZ_AUDIT_LOG (
    AUDIT_ID               NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    TABLE_NAME             VARCHAR2(200)    NOT NULL,
    SOURCE_FILE_NAME       VARCHAR2(500)    NOT NULL,
    SOURCE_FILE_TYPE       VARCHAR2(50),          -- CSV / JSON / XLSX
    SOURCE_SYSTEM          VARCHAR2(200),
    TOTAL_ROWS_READ        NUMBER,
    ROWS_INSERTED          NUMBER,
    ROWS_REJECTED          NUMBER,
    LOAD_STATUS            VARCHAR2(50),          -- SUCCESS / FAILED / PARTIAL
    ERROR_MESSAGE          VARCHAR2(4000),
    LOAD_START_TS          TIMESTAMP        DEFAULT SYSTIMESTAMP,
    LOAD_END_TS            TIMESTAMP,
    BATCH_ID               VARCHAR2(100),
    CREATED_BY             VARCHAR2(100)    DEFAULT USER,
    CREATED_DT             TIMESTAMP        DEFAULT SYSTIMESTAMP
);

COMMENT ON TABLE  BRZ_AUDIT_LOG                  IS 'Source-to-Bronze ingestion audit log';
COMMENT ON COLUMN BRZ_AUDIT_LOG.AUDIT_ID         IS 'Surrogate PK – auto-generated';
COMMENT ON COLUMN BRZ_AUDIT_LOG.TABLE_NAME       IS 'Target bronze table name';
COMMENT ON COLUMN BRZ_AUDIT_LOG.SOURCE_FILE_NAME IS 'Full path / name of the ingested source file';
COMMENT ON COLUMN BRZ_AUDIT_LOG.LOAD_STATUS      IS 'SUCCESS | FAILED | PARTIAL';
COMMENT ON COLUMN BRZ_AUDIT_LOG.BATCH_ID         IS 'Pipeline batch / run identifier';


-- ============================================================
-- SECTION 1 : COUNTY ADMINISTRATION
-- ============================================================

-- 1.1  department
CREATE TABLE BRZ_DEPARTMENT (
    DEPT_ID                VARCHAR2(4000),
    DEPT_CODE              VARCHAR2(4000),
    DEPT_NAME              VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_DEPARTMENT IS 'Bronze – Department reference (source: department.csv)';

-- 1.2  office
CREATE TABLE BRZ_OFFICE (
    OFFICE_ID              VARCHAR2(4000),
    OFFICE_CODE            VARCHAR2(4000),
    OFFICE_NAME            VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_OFFICE IS 'Bronze – Office reference (source: office.csv)';

-- 1.3  employee_category
CREATE TABLE BRZ_EMPLOYEE_CATEGORY (
    EMPLOYEE_CATEGORY_ID   VARCHAR2(4000),
    CATEGORY_CODE          VARCHAR2(4000),
    CATEGORY_NAME          VARCHAR2(4000),
    DESCRIPTION            VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    REFERENCED_AS_FK_IN    VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_EMPLOYEE_CATEGORY IS 'Bronze – Employee Category reference (source: employee_category.csv)';

-- 1.4  resident_complaint_info
CREATE TABLE BRZ_RESIDENT_COMPLAINT_INFO (
    RESIDENT_ID                VARCHAR2(4000),
    RESIDENT_CODE              VARCHAR2(4000),
    FIRST_NAME                 VARCHAR2(4000),
    LAST_NAME                  VARCHAR2(4000),
    DATE_OF_BIRTH              VARCHAR2(4000),
    EMAIL                      VARCHAR2(4000),
    PHONE                      VARCHAR2(4000),
    STREET_ADDRESS             VARCHAR2(4000),
    UNIT                       VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    STATE                      VARCHAR2(4000),
    ZIP_CODE                   VARCHAR2(4000),
    PROPERTY_ID                VARCHAR2(4000),
    IS_PROPERTY_OWNER          VARCHAR2(4000),
    HOUSEHOLD_SIZE             VARCHAR2(4000),
    PREFERRED_CONTACT_METHOD   VARCHAR2(4000),
    PREFERRED_LANGUAGE         VARCHAR2(4000),
    INTAKE_CHANNEL             VARCHAR2(4000),
    CONSENT_TO_CONTACT         VARCHAR2(4000),
    REGISTERED_DATE            VARCHAR2(4000),
    RESIDENT_STATUS            VARCHAR2(4000),
    TOTAL_COMPLAINTS_FILED     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_RESIDENT_COMPLAINT_INFO IS 'Bronze – Resident master info (source: resident_complaint_info.csv)';

-- 1.5  administration_and_hr_grievances
CREATE TABLE BRZ_ADMIN_HR_GRIEVANCES (
    COMPLAINT_ID               VARCHAR2(4000),
    COMPLAINT_CODE             VARCHAR2(4000),
    RESIDENT_ID                VARCHAR2(4000),
    FILING_DATE                VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    COMPLAINANT_TYPE           VARCHAR2(4000),
    COMPLAINANT_EMPLOYEE_ID    VARCHAR2(4000),
    TARGET_EMPLOYEE_ID         VARCHAR2(4000),
    GRIEVANCE_CATEGORY         VARCHAR2(4000),
    SEVERITY_LEVEL             VARCHAR2(4000),
    INVESTIGATING_OFFICE_ID    VARCHAR2(4000),
    DAYS_TO_RESOLVE            VARCHAR2(4000),
    RESOLUTION_OUTCOME         VARCHAR2(4000),
    FINANCIAL_SETTLEMENT       VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_ADMIN_HR_GRIEVANCES IS 'Bronze – HR grievances (source: administration_and_hr_grievances.csv)';

-- 1.6  clerk_board_resolutions
CREATE TABLE BRZ_CLERK_BOARD_RESOLUTIONS (
    RESOLUTION_ID          VARCHAR2(4000),
    RESOLUTION_CODE        VARCHAR2(4000),
    MEETING_DATE           VARCHAR2(4000),
    FREEHOLDER_DIRECTOR    VARCHAR2(4000),
    COMMITTEE_NAME         VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    RESOLUTION_TITLE       VARCHAR2(4000),
    APPROPRIATION_AMOUNT   VARCHAR2(4000),
    VOTE_OUTCOME           VARCHAR2(4000),
    RESOLUTION_STATUS      VARCHAR2(4000),
    AUTHORIZED_BY          VARCHAR2(4000),
    EMPLOYEE_ID            VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_CLERK_BOARD_RESOLUTIONS IS 'Bronze – Clerk board resolutions (source: clerk_board_resolutions.csv)';

-- 1.7  communication_resident_inquiries
CREATE TABLE BRZ_COMMUNICATION_RESIDENT_INQUIRIES (
    INQUIRY_ID                 VARCHAR2(4000),
    INQUIRY_CODE               VARCHAR2(4000),
    RESIDENT_ID                VARCHAR2(4000),
    RECEIVED_DATE              VARCHAR2(4000),
    CHANNEL                    VARCHAR2(4000),
    RESIDENT_MUNICIPALITY      VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    INQUIRY_TOPIC              VARCHAR2(4000),
    SENTIMENT_RATING           VARCHAR2(4000),
    RESPONSE_TURNAROUND_DAYS   VARCHAR2(4000),
    STATUS                     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_COMMUNICATION_RESIDENT_INQUIRIES IS 'Bronze – Resident inquiries (source: communication_resident_inquiries.csv)';

-- 1.8  county_counsel_contracts_litigation
CREATE TABLE BRZ_COUNTY_COUNSEL_CONTRACTS (
    LEGAL_CASE_ID          VARCHAR2(4000),
    LEGAL_CASE_CODE        VARCHAR2(4000),
    RECORD_TYPE            VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    OFFICE_ID              VARCHAR2(4000),
    VENDOR_ID              VARCHAR2(4000),
    EMPLOYEE_ID            VARCHAR2(4000),
    FILED_DATE             VARCHAR2(4000),
    CASE_VALUE             VARCHAR2(4000),
    CASE_STATUS            VARCHAR2(4000),
    SUMMARY_NOTES          VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_COUNTY_COUNSEL_CONTRACTS IS 'Bronze – County counsel / contracts / litigation (source: county_counsel_contracts_litigation.csv)';

-- 1.9  human_resources_master (XLSX)
CREATE TABLE BRZ_HUMAN_RESOURCES_MASTER (
    EMPLOYEE_ID                VARCHAR2(4000),
    EMPLOYEE_CODE              VARCHAR2(4000),
    FIRST_NAME                 VARCHAR2(4000),
    LAST_NAME                  VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    EMPLOYEE_CATEGORY_ID       VARCHAR2(4000),
    JOB_TITLE                  VARCHAR2(4000),
    ANNUAL_SALARY              VARCHAR2(4000),
    HIRE_DATE                  VARCHAR2(4000),
    DATE_OF_BIRTH              VARCHAR2(4000),
    YEARS_EXPERIENCE           VARCHAR2(4000),
    LEAVE_DATE                 VARCHAR2(4000),
    RETIREMENT_AGE             VARCHAR2(4000),
    EXPECTED_RETIREMENT_DATE   VARCHAR2(4000),
    EMAIL                      VARCHAR2(4000),
    PHONE                      VARCHAR2(4000),
    EMPLOYMENT_STATUS          VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_HUMAN_RESOURCES_MASTER IS 'Bronze – HR master (source: human_resources_master.xlsx)';

-- 1.10  it_service_tickets (JSON)
CREATE TABLE BRZ_IT_SERVICE_TICKETS (
    TICKET_ID                  VARCHAR2(4000),
    TICKET_CODE                VARCHAR2(4000),
    CREATED_TIMESTAMP          VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    EMPLOYEE_ID                VARCHAR2(4000),
    LIAISON_EMPLOYEE_ID        VARCHAR2(4000),
    CATEGORY                   VARCHAR2(4000),
    PRIORITY                   VARCHAR2(4000),
    SUPPORT_TIER               VARCHAR2(4000),
    STATUS                     VARCHAR2(4000),
    RESOLUTION_HOURS           VARCHAR2(4000),
    ASSET_TAG                  VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_IT_SERVICE_TICKETS IS 'Bronze – IT service tickets (source: it_service_tickets.json)';


-- ============================================================
-- SECTION 2 : BUSINESS DEVELOPMENT & EDUCATION
-- ============================================================

-- 2.1  vendor
CREATE TABLE BRZ_VENDOR (
    VENDOR_ID              VARCHAR2(4000),
    VENDOR_CODE            VARCHAR2(4000),
    VENDOR_NAME            VARCHAR2(4000),
    PRIMARY_ITEM_CATEGORY  VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_VENDOR IS 'Bronze – Vendor reference (source: vendor.csv)';

-- 2.2  economic_business_registry (XLSX – header on row 5)
CREATE TABLE BRZ_ECONOMIC_BUSINESS_REGISTRY (
    BUSINESS_ID                VARCHAR2(4000),
    BUSINESS_CODE              VARCHAR2(4000),
    BUSINESS_NAME              VARCHAR2(4000),
    PROPERTY_ID                VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    INDUSTRY_SECTOR            VARCHAR2(4000),
    EMPLOYEE_COUNT             VARCHAR2(4000),
    ESTIMATED_ANNUAL_REVENUE   VARCHAR2(4000),
    IS_ENTERPRISE_ZONE         VARCHAR2(4000),
    REGISTERED_DATE            VARCHAR2(4000),
    STATUS                     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_ECONOMIC_BUSINESS_REGISTRY IS 'Bronze – Business registry (source: economic_business_registry.xlsx, header row 5)';

-- 2.3  business_and_education_complaints
CREATE TABLE BRZ_BUSINESS_EDUCATION_COMPLAINTS (
    COMPLAINT_ID           VARCHAR2(4000),
    COMPLAINT_CODE         VARCHAR2(4000),
    RESIDENT_ID            VARCHAR2(4000),
    FILING_DATE            VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    OFFICE_ID              VARCHAR2(4000),
    BUSINESS_ID            VARCHAR2(4000),
    PROPERTY_ID            VARCHAR2(4000),
    MUNICIPALITY           VARCHAR2(4000),
    COMPLAINT_CATEGORY     VARCHAR2(4000),
    PRIORITY_TIER          VARCHAR2(4000),
    EMPLOYEE_ID            VARCHAR2(4000),
    INVESTIGATION_DAYS     VARCHAR2(4000),
    RESOLUTION_STATUS      VARCHAR2(4000),
    REMEDIATION_ACTION     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_BUSINESS_EDUCATION_COMPLAINTS IS 'Bronze – Business/education complaints (source: business_and_education_complaints.csv)';

-- 2.4  cultural_heritage_grants_sites
CREATE TABLE BRZ_CULTURAL_HERITAGE_GRANTS (
    SITE_GRANT_ID          VARCHAR2(4000),
    SITE_GRANT_CODE        VARCHAR2(4000),
    ENTITY_TYPE            VARCHAR2(4000),
    ENTITY_NAME            VARCHAR2(4000),
    MUNICIPALITY           VARCHAR2(4000),
    PROPERTY_ID            VARCHAR2(4000),
    VENDOR_ID              VARCHAR2(4000),
    AWARDED_FUNDING        VARCHAR2(4000),
    ANNUAL_VISITORS        VARCHAR2(4000),
    PRESERVATION_STATUS    VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_CULTURAL_HERITAGE_GRANTS IS 'Bronze – Cultural heritage grants & sites (source: cultural_heritage_grants_sites.csv)';

-- 2.5  extension_service_agriculture
CREATE TABLE BRZ_EXTENSION_SERVICE_AGRICULTURE (
    SERVICE_TICKET_ID       VARCHAR2(4000),
    SERVICE_TICKET_CODE     VARCHAR2(4000),
    SERVICE_DATE            VARCHAR2(4000),
    PROPERTY_ID             VARCHAR2(4000),
    MUNICIPALITY            VARCHAR2(4000),
    CROP_TYPE               VARCHAR2(4000),
    SOIL_PH_LEVEL           VARCHAR2(4000),
    NITROGEN_PPM            VARCHAR2(4000),
    PESTICIDE_CERT_STATUS   VARCHAR2(4000),
    EMPLOYEE_ID             VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT             TIMESTAMP       DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID            VARCHAR2(100),
    BRZ_SOURCE_FILE         VARCHAR2(500),
    BRZ_CREATED_BY          VARCHAR2(100)   DEFAULT USER,
    BRZ_RECORD_STATUS       VARCHAR2(20)    DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_EXTENSION_SERVICE_AGRICULTURE IS 'Bronze – Extension service / agriculture (source: extension_service_agriculture.csv)';

-- 2.6  real_estate_county_leases
CREATE TABLE BRZ_REAL_ESTATE_COUNTY_LEASES (
    LEASE_ID               VARCHAR2(4000),
    LEASE_CODE             VARCHAR2(4000),
    PROPERTY_ID            VARCHAR2(4000),
    PROPERTY_DESCRIPTION   VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    OFFICE_ID              VARCHAR2(4000),
    TENURE_TYPE            VARCHAR2(4000),
    VENDOR_ID              VARCHAR2(4000),
    MONTHLY_LEASE_COST     VARCHAR2(4000),
    SQ_FOOTAGE             VARCHAR2(4000),
    LEASE_COMMENCE_DATE    VARCHAR2(4000),
    LEASE_EXPIRATION_DATE  VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_REAL_ESTATE_COUNTY_LEASES IS 'Bronze – County leases (source: real_estate_county_leases.csv)';

-- 2.7  schools_superintendent_metrics
CREATE TABLE BRZ_SCHOOLS_SUPERINTENDENT_METRICS (
    RECORD_ID                  VARCHAR2(4000),
    RECORD_CODE                VARCHAR2(4000),
    DISTRICT_NAME              VARCHAR2(4000),
    SCHOOL_NAME                VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    ACADEMIC_YEAR              VARCHAR2(4000),
    STUDENT_ENROLLMENT         VARCHAR2(4000),
    STATE_AID_ALLOCATION       VARCHAR2(4000),
    BUDGET_LINE_CODE           VARCHAR2(4000),
    GRADUATION_RATE_PCT        VARCHAR2(4000),
    PER_PUPIL_EXPENDITURE      VARCHAR2(4000),
    EMPLOYEE_ID                VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_SCHOOLS_SUPERINTENDENT_METRICS IS 'Bronze – Schools superintendent metrics (source: schools_superintendent_metrics.csv)';

-- 2.8  workforce_training_participants (JSON)
CREATE TABLE BRZ_WORKFORCE_TRAINING_PARTICIPANTS (
    PARTICIPANT_ID             VARCHAR2(4000),
    PARTICIPANT_CODE           VARCHAR2(4000),
    ENROLLED_PROGRAM           VARCHAR2(4000),
    ENROLLMENT_DATE            VARCHAR2(4000),
    COMPLETION_STATUS          VARCHAR2(4000),
    HOURLY_WAGE_PRE_TRAINING   VARCHAR2(4000),
    HOURLY_WAGE_POST_TRAINING  VARCHAR2(4000),
    STIPEND_DISBURSED          VARCHAR2(4000),
    FUNDING_BUDGET_CODE        VARCHAR2(4000),
    PLACED_BUSINESS_ID         VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_WORKFORCE_TRAINING_PARTICIPANTS IS 'Bronze – Workforce training participants (source: workforce_training_participants.json)';

-- 2.9  gis_county_properties (JSON)
CREATE TABLE BRZ_GIS_COUNTY_PROPERTIES (
    PROPERTY_ID            VARCHAR2(4000),
    PROPERTY_CODE          VARCHAR2(4000),
    MUNICIPALITY           VARCHAR2(4000),
    LAND_USE_TYPE          VARCHAR2(4000),
    ZONING_CODE            VARCHAR2(4000),
    LOT_SIZE_SQFT          VARCHAR2(4000),
    ASSESSED_VALUE         VARCHAR2(4000),
    FLOOD_ZONE             VARCHAR2(4000),
    LATITUDE               VARCHAR2(4000),
    LONGITUDE              VARCHAR2(4000),
    LAST_SURVEY_DATE       VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_GIS_COUNTY_PROPERTIES IS 'Bronze – GIS county properties (source: gis_county_properties.json)';


-- ============================================================
-- SECTION 3 : DEPARTMENT OF FINANCE
-- ============================================================

-- 3.1  budget_appropriations_actuals (XLSX – header on row 4)
CREATE TABLE BRZ_BUDGET_APPROPRIATIONS_ACTUALS (
    BUDGET_RECORD_ID           VARCHAR2(4000),
    BUDGET_RECORD_CODE         VARCHAR2(4000),
    FISCAL_YEAR                VARCHAR2(4000),
    BUDGET_LINE_CODE           VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    APPROPRIATION_CATEGORY     VARCHAR2(4000),
    ADOPTED_BUDGET_AMOUNT      VARCHAR2(4000),
    MODIFIED_BUDGET_AMOUNT     VARCHAR2(4000),
    COMMITTED_ENCUMBRANCES     VARCHAR2(4000),
    ACTUAL_EXPENDITURES        VARCHAR2(4000),
    AVAILABLE_BALANCE          VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_BUDGET_APPROPRIATIONS_ACTUALS IS 'Bronze – Budget appropriations & actuals (source: budget_appropriations_actuals.xlsx, header row 4)';

-- 3.2  financial_management_bonds_debt (JSON)
CREATE TABLE BRZ_FINANCIAL_MGMT_BONDS_DEBT (
    BOND_ID                        VARCHAR2(4000),
    BOND_CODE                      VARCHAR2(4000),
    SERIES_TITLE                   VARCHAR2(4000),
    DEPT_ID                        VARCHAR2(4000),
    ISSUANCE_DATE                  VARCHAR2(4000),
    MATURITY_DATE                  VARCHAR2(4000),
    ORIGINAL_PRINCIPAL_AMOUNT      VARCHAR2(4000),
    COUPON_RATE_PCT                VARCHAR2(4000),
    ANNUAL_DEBT_SERVICE_AMOUNT     VARCHAR2(4000),
    CREDIT_RATING                  VARCHAR2(4000),
    TRUSTEE_BANK                   VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                    TIMESTAMP  DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID                   VARCHAR2(100),
    BRZ_SOURCE_FILE                VARCHAR2(500),
    BRZ_CREATED_BY                 VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS              VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_FINANCIAL_MGMT_BONDS_DEBT IS 'Bronze – Bonds & debt management (source: financial_management_bonds_debt.json)';

-- 3.3  general_ledger_transactions
CREATE TABLE BRZ_GENERAL_LEDGER_TRANSACTIONS (
    JOURNAL_ENTRY_ID       VARCHAR2(4000),
    JOURNAL_ENTRY_CODE     VARCHAR2(4000),
    POSTING_DATE           VARCHAR2(4000),
    FISCAL_YEAR            VARCHAR2(4000),
    FISCAL_QUARTER         VARCHAR2(4000),
    ACCOUNT_NUMBER         VARCHAR2(4000),
    ACCOUNT_NAME           VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    OFFICE_ID              VARCHAR2(4000),
    DEBIT_AMOUNT           VARCHAR2(4000),
    CREDIT_AMOUNT          VARCHAR2(4000),
    BUDGET_LINE_CODE       VARCHAR2(4000),
    REFERENCE_VOUCHER_NO   VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_GENERAL_LEDGER_TRANSACTIONS IS 'Bronze – General ledger (source: general_ledger_transactions.csv)';

-- 3.4  independent_auditor_reports
CREATE TABLE BRZ_INDEPENDENT_AUDITOR_REPORTS (
    AUDIT_FINDING_ID           VARCHAR2(4000),
    AUDIT_FINDING_CODE         VARCHAR2(4000),
    AUDIT_FISCAL_YEAR          VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    FINDING_CATEGORY           VARCHAR2(4000),
    RISK_SEVERITY              VARCHAR2(4000),
    NJ_STATUTE_REFERENCE       VARCHAR2(4000),
    AUDIT_OBSERVATION          VARCHAR2(4000),
    TARGET_REMEDIATION_DATE    VARCHAR2(4000),
    AUDITING_FIRM              VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_INDEPENDENT_AUDITOR_REPORTS IS 'Bronze – Independent auditor reports (source: independent_auditor_reports.csv)';

-- 3.5  purchasing_and_procurement
CREATE TABLE BRZ_PURCHASING_AND_PROCUREMENT (
    PO_ID                  VARCHAR2(4000),
    PO_NUMBER              VARCHAR2(4000),
    ORDER_DATE             VARCHAR2(4000),
    VENDOR_ID              VARCHAR2(4000),
    DEPT_ID                VARCHAR2(4000),
    OFFICE_ID              VARCHAR2(4000),
    EMPLOYEE_ID            VARCHAR2(4000),
    ITEM_CATEGORY          VARCHAR2(4000),
    PO_AMOUNT              VARCHAR2(4000),
    PAYMENT_STATUS         VARCHAR2(4000),
    BUDGET_LINE_CODE       VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_PURCHASING_AND_PROCUREMENT IS 'Bronze – Purchasing & procurement (source: purchasing_and_procurement.csv)';

-- 3.6  tax_appeals_and_vendor_disputes
CREATE TABLE BRZ_TAX_APPEALS_VENDOR_DISPUTES (
    APPEAL_COMPLAINT_ID        VARCHAR2(4000),
    APPEAL_COMPLAINT_CODE      VARCHAR2(4000),
    FILING_DATE                VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    PROPERTY_ID                VARCHAR2(4000),
    VENDOR_ID                  VARCHAR2(4000),
    PO_ID                      VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    DISPUTE_CATEGORY           VARCHAR2(4000),
    DISPUTED_AMOUNT            VARCHAR2(4000),
    TAX_BOARD_DOCKET_NO        VARCHAR2(4000),
    HEARING_OUTCOME            VARCHAR2(4000),
    ADJUSTED_SETTLEMENT_AMOUNT VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_TAX_APPEALS_VENDOR_DISPUTES IS 'Bronze – Tax appeals & vendor disputes (source: tax_appeals_and_vendor_disputes.csv)';

-- 3.7  tax_board_assessments (pipe-delimited)
CREATE TABLE BRZ_TAX_BOARD_ASSESSMENTS (
    ASSESSMENT_ID                  VARCHAR2(4000),
    ASSESSMENT_CODE                VARCHAR2(4000),
    TAX_YEAR                       VARCHAR2(4000),
    PROPERTY_ID                    VARCHAR2(4000),
    MUNICIPALITY                   VARCHAR2(4000),
    PROPERTY_CLASS                 VARCHAR2(4000),
    LAND_ASSESSED_VAL              VARCHAR2(4000),
    IMPROVEMENT_ASSESSED_VAL       VARCHAR2(4000),
    TOTAL_ASSESSED_VAL             VARCHAR2(4000),
    EQUALIZATION_RATIO_PCT         VARCHAR2(4000),
    ANNUAL_TAX_BILLED              VARCHAR2(4000),
    PAYMENT_DELINQUENT_FLAG        VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                    TIMESTAMP  DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID                   VARCHAR2(100),
    BRZ_SOURCE_FILE                VARCHAR2(500),
    BRZ_CREATED_BY                 VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS              VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_TAX_BOARD_ASSESSMENTS IS 'Bronze – Tax board assessments (source: tax_board_assessments.csv, pipe-delimited)';


-- ============================================================
-- SECTION 4 : PUBLIC SAFETY & HEALTH
-- ============================================================

-- 4.1  adult_corrections_bookings (JSON)
CREATE TABLE BRZ_ADULT_CORRECTIONS_BOOKINGS (
    BOOKING_ID                         VARCHAR2(4000),
    BOOKING_CODE                       VARCHAR2(4000),
    BOOKING_DATE                       VARCHAR2(4000),
    INMATE_ID                          VARCHAR2(4000),
    ARRESTING_AGENCY                   VARCHAR2(4000),
    CHARGE_CODE                        VARCHAR2(4000),
    BAIL_SET_AMOUNT                    VARCHAR2(4000),
    STATUS                             VARCHAR2(4000),
    HOUSING_UNIT                       VARCHAR2(4000),
    REHABILITATION_PROGRAM_ENROLLED    VARCHAR2(4000),
    COURT_DOCKET_REF                   VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                        TIMESTAMP  DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID                       VARCHAR2(100),
    BRZ_SOURCE_FILE                    VARCHAR2(500),
    BRZ_CREATED_BY                     VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS                  VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_ADULT_CORRECTIONS_BOOKINGS IS 'Bronze – Adult corrections bookings (source: adult_corrections_bookings.json)';

-- 4.2  emergency_management_911_incidents
CREATE TABLE BRZ_EMERGENCY_MGMT_911_INCIDENTS (
    INCIDENT_ID                VARCHAR2(4000),
    INCIDENT_CODE              VARCHAR2(4000),
    CALL_TIMESTAMP             VARCHAR2(4000),
    CALL_TYPE                  VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    PROPERTY_ID                VARCHAR2(4000),
    LATITUDE                   VARCHAR2(4000),
    LONGITUDE                  VARCHAR2(4000),
    RESPONSE_TIME_SECONDS      VARCHAR2(4000),
    PRIMARY_RESPONDING_UNIT    VARCHAR2(4000),
    EMPLOYEE_ID                VARCHAR2(4000),
    SEVERITY_CODE              VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_EMERGENCY_MGMT_911_INCIDENTS IS 'Bronze – 911 incidents (source: emergency_management_911_incidents.csv)';

-- 4.3  health_and_environmental_inspections
CREATE TABLE BRZ_HEALTH_ENV_INSPECTIONS (
    INSPECTION_ID          VARCHAR2(4000),
    INSPECTION_CODE        VARCHAR2(4000),
    INSPECTION_DATE        VARCHAR2(4000),
    BUSINESS_ID            VARCHAR2(4000),
    PROPERTY_ID            VARCHAR2(4000),
    FACILITY_TYPE          VARCHAR2(4000),
    EMPLOYEE_ID            VARCHAR2(4000),
    DEMERIT_POINTS         VARCHAR2(4000),
    SANITARY_GRADE         VARCHAR2(4000),
    REINSPECTION_REQUIRED  VARCHAR2(4000),
    ENFORCEMENT_NOTICE     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT            TIMESTAMP        DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID           VARCHAR2(100),
    BRZ_SOURCE_FILE        VARCHAR2(500),
    BRZ_CREATED_BY         VARCHAR2(100)    DEFAULT USER,
    BRZ_RECORD_STATUS      VARCHAR2(20)     DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_HEALTH_ENV_INSPECTIONS IS 'Bronze – Health & environmental inspections (source: health_and_environmental_inspections.csv)';

-- 4.4  inspections_weights_consumer_fraud
CREATE TABLE BRZ_INSPECTIONS_WEIGHTS_FRAUD (
    TEST_ID                    VARCHAR2(4000),
    TEST_CODE                  VARCHAR2(4000),
    TEST_DATE                  VARCHAR2(4000),
    BUSINESS_ID                VARCHAR2(4000),
    PROPERTY_ID                VARCHAR2(4000),
    COMMERCIAL_DEVICE_TYPE     VARCHAR2(4000),
    EMPLOYEE_ID                VARCHAR2(4000),
    CALIBRATION_RESULT         VARCHAR2(4000),
    CIVIL_PENALTY_LEVIED       VARCHAR2(4000),
    CONSUMER_COMPLAINT_REF     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_INSPECTIONS_WEIGHTS_FRAUD IS 'Bronze – Weights & consumer fraud inspections (source: inspections_weights_consumer_fraud.csv)';

-- 4.5  medical_examiner_investigations (JSON)
CREATE TABLE BRZ_MEDICAL_EXAMINER_INVESTIGATIONS (
    ME_CASE_ID                         VARCHAR2(4000),
    ME_CASE_CODE                       VARCHAR2(4000),
    INVESTIGATION_DATE                 VARCHAR2(4000),
    INVESTIGATION_LOCATION_PROPERTY_ID VARCHAR2(4000),
    RELATED_INCIDENT_ID                VARCHAR2(4000),
    EMPLOYEE_ID                        VARCHAR2(4000),
    MANNER_OF_DEATH                    VARCHAR2(4000),
    AUTOPSY_STATUS                     VARCHAR2(4000),
    TOXICOLOGY_SCREEN_COMPLETED        VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                        TIMESTAMP  DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID                       VARCHAR2(100),
    BRZ_SOURCE_FILE                    VARCHAR2(500),
    BRZ_CREATED_BY                     VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS                  VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_MEDICAL_EXAMINER_INVESTIGATIONS IS 'Bronze – Medical examiner investigations (source: medical_examiner_investigations.json)';

-- 4.6  prosecutor_criminal_filings
CREATE TABLE BRZ_PROSECUTOR_CRIMINAL_FILINGS (
    CASE_FILING_ID                 VARCHAR2(4000),
    CASE_FILING_CODE               VARCHAR2(4000),
    DOCKET_NUMBER                  VARCHAR2(4000),
    RELATED_INCIDENT_ID            VARCHAR2(4000),
    EMPLOYEE_ID                    VARCHAR2(4000),
    STATUTORY_OFFENSE              VARCHAR2(4000),
    OFFENSE_DEGREE                 VARCHAR2(4000),
    COURT_BRANCH                   VARCHAR2(4000),
    PLEA_STATUS                    VARCHAR2(4000),
    GRAND_JURY_INDICTMENT_FLAG     VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                    TIMESTAMP  DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID                   VARCHAR2(100),
    BRZ_SOURCE_FILE                VARCHAR2(500),
    BRZ_CREATED_BY                 VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS              VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_PROSECUTOR_CRIMINAL_FILINGS IS 'Bronze – Prosecutor criminal filings (source: prosecutor_criminal_filings.csv)';

-- 4.7  public_safety_and_health_complaints
CREATE TABLE BRZ_PUBLIC_SAFETY_HEALTH_COMPLAINTS (
    COMPLAINT_ID               VARCHAR2(4000),
    COMPLAINT_CODE             VARCHAR2(4000),
    RESIDENT_ID                VARCHAR2(4000),
    INCIDENT_TIMESTAMP         VARCHAR2(4000),
    DEPT_ID                    VARCHAR2(4000),
    OFFICE_ID                  VARCHAR2(4000),
    BUSINESS_ID                VARCHAR2(4000),
    PROPERTY_ID                VARCHAR2(4000),
    RELATED_911_INCIDENT_ID    VARCHAR2(4000),
    EMPLOYEE_ID                VARCHAR2(4000),
    COMPLAINT_TYPE             VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    INVESTIGATION_FINDING      VARCHAR2(4000),
    SANCTIONS_OR_PENALTY       VARCHAR2(4000),
    CASE_CLOSED_DATE           VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_PUBLIC_SAFETY_HEALTH_COMPLAINTS IS 'Bronze – Public safety & health complaints (source: public_safety_and_health_complaints.csv)';

-- 4.8  sheriff_dispatch_and_warrants
CREATE TABLE BRZ_SHERIFF_DISPATCH_AND_WARRANTS (
    DISPATCH_LOG_ID            VARCHAR2(4000),
    DISPATCH_LOG_CODE          VARCHAR2(4000),
    DISPATCH_TIMESTAMP         VARCHAR2(4000),
    RELATED_911_INCIDENT_ID    VARCHAR2(4000),
    EMPLOYEE_ID                VARCHAR2(4000),
    MUNICIPALITY               VARCHAR2(4000),
    PATROL_SECTOR              VARCHAR2(4000),
    ACTION_TAKEN               VARCHAR2(4000),
    ARREST_EXECUTED_FLAG       VARCHAR2(4000),
    WARRANT_REFERENCE_NO       VARCHAR2(4000),
    COURT_DOCKET_REF           VARCHAR2(4000),
    -- ---- Audit Columns ----
    BRZ_LOAD_DT                TIMESTAMP    DEFAULT SYSTIMESTAMP,
    BRZ_BATCH_ID               VARCHAR2(100),
    BRZ_SOURCE_FILE            VARCHAR2(500),
    BRZ_CREATED_BY             VARCHAR2(100) DEFAULT USER,
    BRZ_RECORD_STATUS          VARCHAR2(20)  DEFAULT 'ACTIVE'
);
COMMENT ON TABLE BRZ_SHERIFF_DISPATCH_AND_WARRANTS IS 'Bronze – Sheriff dispatch & warrants (source: sheriff_dispatch_and_warrants.csv)';

-- ============================================================
-- END OF BRONZE LAYER DDL
-- Total tables: 1 audit log + 28 source tables
-- ============================================================

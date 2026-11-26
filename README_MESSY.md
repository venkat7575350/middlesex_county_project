# Middlesex County dataset - v3.1 MESSY edition (adds the resident file)

Same 4 domains and tables as v2, plus a new resident master file. The data now behaves like data pulled from many county systems:
Freeholder minutes, HR/payroll, AS/400 mainframe, 911 CAD, Tax Board, AP/GL, Sheriff RMS, the 311 hotline and the web portal. About 614,000 rows (v2 had 597,050).

- `DATA_DICTIONARY_intended_schema.csv` = what the columns SHOULD look like (v2 dictionary + the new resident table and FKs).
- `MESSINESS_ANSWER_KEY.csv` = every injected problem (table, column, issue, rows affected, example, real-life reason).
  Profile the data and find the problems yourself first, then use the key to grade your cleaning.

## NEW in v3.1: resident file
`01_county_administration/resident_complaint_info.csv` (9,000 synthetic residents plus duplicates, about 9,500 rows): resident_id, resident_code, name, date of birth, email, phone,
street address, unit, municipality, state, zip, home property_id (FK to GIS), owner/renter flag, household size, preferred contact method and language, intake channel,
consent, registered date, status and a derived `total_complaints_filed`.
All names, emails (example.com/.net/.org) and phone numbers (555 exchange) are generated, not real people.

New FK `resident_id` (third column) in `communication_resident_inquiries.csv`, `public_safety_and_health_complaints.csv`, `business_and_education_complaints.csv`
and `administration_and_hr_grievances.csv` (only for "Resident / Public Citizen" complainants). NULL = anonymous.

Resident mess: nickname / initial / title / suffix / swapped names, mojibake (JosÃ©) and stripped accents, address suffix and case variants (St / Street / STREET),
whole address in one field, PO boxes, missing street numbers, placeholder addresses, unit format drift, state spelled 7 ways, zip with lost leading zero / ZIP+4 / wrong zip for the town,
malformed or shared emails, phones with extensions or two numbers, placeholder phones, mixed flags and categories, minors and >110 years old, registered before birth,
invalid household size, stale `total_complaints_filed`, the same person registered twice (new id, nickname, other address spelling), exact duplicates, ANONYMOUS placeholder residents.
In the complaint tables: orphan resident_ids, 0/-1/9999 sentinels, complaints on the ANONYMOUS rows, residents from another town, extra NULLs.
Org-chart link: the Communication office (Stacey Bersani, Director) runs resident intake, so `intake_channel` reuses the five channels of the inquiries table.

## Where the rest of the mess comes from (tied to your three org charts)
| Org-chart fact | Mess built from it |
|---|---|
| Jan-2015 vs May-2015 charts rename Finance offices (Budget / Financial Management / Ledgers -> Budgets / Financial Administration / General Ledger) | `office.csv` has the SAME `office_code` twice (ids 13/28, 14/29, 15/30); fact tables point to both |
| Charts show 5 departments + County Administration; data only had 3 + Admin | `department.csv` lists Infrastructure Mgmt (5) and Community Services (6) + 11 offices with no fact data; duplicate DEPT_PSH (id 7); some fact rows carry orphan dept/office ids |
| Office / department wording ("Emergency Mgt & Prep.", "Wts & Measures / Cons Affairs Division") | name variants in dimensions and in free text (resolution titles, audit observations, legal notes) |
| Freeholder Director Ronald G. Rios, Deputy Director Carol Bellante, 5 committees | name / committee spelling variants; Deputy Director authorizing some resolutions; status vs vote contradictions |
| IT chart: 3 support tiers, 4 department liaisons, vendors, a vacant AS400 manager | tier labels in many styles; liaison not matching ticket department; vacancies loaded as "VACANT" employees; interim titles |
| Independent Auditor "Hodulik and Morrison" | 6 spellings; statute citations in 4 styles |
| Superior Court / Prosecutor / Sheriff / Corrections chain | docket, warrant and inmate id formats differ between tables |

## Problem types in all tables
Mixed date and timestamp formats (DD/MM vs MM/DD, 1900-01-01, 9999-12-31, 2025-02-30) - numbers stored as text ($, commas, "~", "ppm") - negatives, zeros, decimal-slip outliers -
percent vs fraction - NULLs and disguised NULLs (N/A, -, unknown) - inconsistent categories - municipality spelled many ways (Twp/Boro/City, S./So., typos) -
business-key format drift - exact duplicates - near-duplicates with new PKs - orphan FKs and sentinel ids - logical contradictions (closed before opened, Approved device with penalty,
County Owned with rent, etc.) - swapped lat/long - JSON records with missing keys.

## File-format quirks
| File | Quirk |
|---|---|
| `communication_resident_inquiries.csv` | semicolon-delimited |
| `tax_board_assessments.csv` | pipe-delimited |
| `vendor.csv` | Windows-1252 encoding, HTML entities (&amp;), test vendors |
| `sheriff_dispatch_and_warrants.csv` | UTF-8 BOM |
| `clerk_board_resolutions.csv` | CRLF line endings |
| `independent_auditor_reports.csv` | `# End of extract` footer line |
| `economic_business_registry.xlsx` (Business_Registry) | 3 title rows above the header + TOTAL row |
| `budget_appropriations_actuals.xlsx` (Adopted_Appropriations) | 2 title rows above the header + TOTAL row |
| `it_service_tickets.json` | shuffled order; some records miss keys |
| all JSON files | some records miss keys (schema drift) |

## Suggested cleaning order
1. Ingest every file (delimiter / encoding / header rows / footers) and profile it.
2. Standardize dimensions first: department, office (duplicate codes), employee_category, vendor and resident (fuzzy dedupe), municipality (25 valid names).
3. Standardize types and formats: dates, timestamps, numbers, flags, keys, zip codes, phones.
4. Remove exact duplicates, resolve near-duplicates (survivor rules), re-point complaint resident_ids to the surviving resident.
5. Fix or quarantine orphans and invalid values; keep a reject table with the reason.
6. Run business-rule checks (closed >= opened, debit xor credit, maturity > issuance, net pay = gross - deductions, total_complaints_filed = count of complaints...).
7. Compare your fixes with `MESSINESS_ANSWER_KEY.csv`.

-- =====================================================================
-- Practice dataset: bank medallion pipeline on Databricks
-- Creates catalog/schemas + 3 "source" bronze tables with dummy data.
-- Data contains INTENTIONAL quality issues (marked below) so your
-- silver-layer expectations have something to catch.
-- Run in a Databricks SQL editor or notebook (SQL cells).
-- =====================================================================

CREATE CATALOG IF NOT EXISTS nab_dev;
CREATE SCHEMA IF NOT EXISTS nab_dev.bronze;
CREATE SCHEMA IF NOT EXISTS nab_dev.silver;
CREATE SCHEMA IF NOT EXISTS nab_dev.gold;

-- =====================================================================
-- SOURCE 1: Core banking (Oracle CDC feed) -> loan facilities
-- Two month-end snapshots: 2026-03-31 (Q1) and 2026-06-30 (Q2)
-- Dirty rows: 1 exact CDC duplicate, 1 NULL client_id, 1 negative balance
-- =====================================================================
CREATE OR REPLACE TABLE nab_dev.bronze.loan_facility_raw (
  facility_id        STRING,
  client_id          STRING,
  product_cd         STRING,   -- TL=term loan, RC=revolving credit, OD=overdraft
  drawn_balance      DECIMAL(18,2),
  undrawn_commitment DECIMAL(18,2),
  ccf                DECIMAL(4,2),   -- credit conversion factor
  last_due_dt        DATE,
  risk_grade_cd      INT,            -- 1 = best, 10 = default
  status             STRING,         -- ACTIVE / CLOSED / DORMANT
  snapshot_dt        DATE,
  cdc_seq            BIGINT,
  cdc_op             STRING,         -- I=insert, U=update
  _ingested_at       TIMESTAMP,
  _source_file       STRING
);

INSERT INTO nab_dev.bronze.loan_facility_raw VALUES
-- ---------- Q1 snapshot (2026-03-31): everyone fairly healthy ----------
('F001','C001','TL', 5200000.00, 800000.00, 0.75, DATE'2026-03-25', 3, 'ACTIVE', DATE'2026-03-31', 1001,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F002','C002','RC', 3100000.00, 2900000.00, 0.50, DATE'2026-03-28', 4, 'ACTIVE', DATE'2026-03-31', 1002,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F003','C003','TL', 7800000.00, 200000.00, 0.75, DATE'2026-03-30', 2, 'ACTIVE', DATE'2026-03-31', 1003,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F003','C003','TL', 7800000.00, 200000.00, 0.75, DATE'2026-03-30', 2, 'ACTIVE', DATE'2026-03-31', 1003,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),  -- DIRTY: exact CDC duplicate (same facility_id + cdc_seq)
('F004','C004','OD',  450000.00, 550000.00, 1.00, DATE'2026-03-29', 3, 'ACTIVE', DATE'2026-03-31', 1004,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F005','C005','TL', 2600000.00, 400000.00, 0.75, DATE'2026-03-20', 4, 'ACTIVE', DATE'2026-03-31', 1005,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F006','C006','RC', 1200000.00, 1800000.00, 0.50, DATE'2026-03-31', 2, 'ACTIVE', DATE'2026-03-31', 1006,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F007','C007','TL', 9400000.00, 600000.00, 0.75, DATE'2026-03-27', 3, 'ACTIVE', DATE'2026-03-31', 1007,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F008','C008','RC', 4100000.00, 900000.00, 0.50, DATE'2026-03-31', 3, 'ACTIVE', DATE'2026-03-31', 1008,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F009','C009','TL', 1500000.00, 500000.00, 0.75, DATE'2026-03-26', 5, 'ACTIVE', DATE'2026-03-31', 1009,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),
('F010','C010','OD',  300000.00, 700000.00, 1.00, DATE'2026-03-31', 2, 'ACTIVE', DATE'2026-03-31', 1010,'I', TIMESTAMP'2026-04-01 02:10:00','ora_cdc_20260401.dat'),

-- ---------- Q2 snapshot (2026-06-30): stress appears ----------
-- C002: grade 4 -> 6 AND 45 days past due  => stressed
('F002','C002','RC', 5800000.00,  200000.00, 0.50, DATE'2026-05-16', 6, 'ACTIVE', DATE'2026-06-30', 2002,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
-- C005: 62 days past due                    => stressed
('F005','C005','TL', 2600000.00,  400000.00, 0.75, DATE'2026-04-29', 5, 'ACTIVE', DATE'2026-06-30', 2005,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
-- C008: utilization 4.9M / 5.0M = 98%       => stressed
('F008','C008','RC', 4900000.00,  100000.00, 0.50, DATE'2026-06-28', 4, 'ACTIVE', DATE'2026-06-30', 2008,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
-- healthy clients
('F001','C001','TL', 5000000.00, 1000000.00, 0.75, DATE'2026-06-25', 3, 'ACTIVE', DATE'2026-06-30', 2001,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
('F003','C003','TL', 7500000.00,  500000.00, 0.75, DATE'2026-06-29', 2, 'ACTIVE', DATE'2026-06-30', 2003,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
('F004','C004','OD',  400000.00,  600000.00, 1.00, DATE'2026-06-30', 3, 'ACTIVE', DATE'2026-06-30', 2004,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
('F006','C006','RC', 1100000.00, 1900000.00, 0.50, DATE'2026-06-30', 2, 'ACTIVE', DATE'2026-06-30', 2006,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
('F007','C007','TL', 9200000.00,  800000.00, 0.75, DATE'2026-06-27', 3, 'ACTIVE', DATE'2026-06-30', 2007,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
('F009','C009','TL', 1400000.00,  600000.00, 0.75, DATE'2026-06-26', 4, 'ACTIVE', DATE'2026-06-30', 2009,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),
('F010','C010','OD',  250000.00,  750000.00, 1.00, DATE'2026-06-30', 2, 'ACTIVE', DATE'2026-06-30', 2010,'U', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),

-- ---------- DIRTY rows to be dropped in silver ----------
('F011', NULL ,'TL',  900000.00,  100000.00, 0.75, DATE'2026-06-15', 6, 'ACTIVE', DATE'2026-06-30', 2011,'I', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat'),  -- DIRTY: NULL client_id
('F012','C099','TL', -125000.00,        0.00, 0.75, DATE'2026-06-10', 7, 'ACTIVE', DATE'2026-06-30', 2012,'I', TIMESTAMP'2026-07-01 02:10:00','ora_cdc_20260701.dat');  -- DIRTY: negative drawn_balance + unknown client

-- =====================================================================
-- SOURCE 3: CRM (Salesforce) -> clients + RM assignments
-- Dirty rows: duplicate Salesforce id, inconsistent country codes,
-- one client (C099) referenced by loans but missing here (orphan test)
-- =====================================================================
CREATE OR REPLACE TABLE nab_dev.bronze.client_raw (
  sf_id        STRING,
  client_id    STRING,
  client_name  STRING,
  segment      STRING,        -- CORP / SME
  industry_cd  STRING,
  country_cd   STRING,        -- deliberately inconsistent: VN / Vietnam / vn
  created_at   TIMESTAMP,
  _ingested_at TIMESTAMP
);

INSERT INTO nab_dev.bronze.client_raw VALUES
('SF001','C001','Saigon Textiles JSC',       'CORP','C13','VN',      TIMESTAMP'2021-03-12 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF002','C002','Mekong AgriFoods Co',       'CORP','A01','Vietnam', TIMESTAMP'2019-11-02 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF003','C003','Delta Logistics Ltd',       'CORP','H52','VN',      TIMESTAMP'2020-06-21 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF004','C004','Lotus Retail Group',        'SME' ,'G47','vn',      TIMESTAMP'2022-01-15 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF005','C005','Pacific Steel Trading',     'CORP','C24','VN',      TIMESTAMP'2018-09-30 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF005','C005','Pacific Steel Trading',     'CORP','C24','VN',      TIMESTAMP'2018-09-30 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),  -- DIRTY: duplicate sf_id
('SF006','C006','Annam Pharma JSC',          'CORP','C21','Vietnam', TIMESTAMP'2021-08-08 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF007','C007','Red River Construction',    'CORP','F41','VN',      TIMESTAMP'2017-04-19 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF008','C008','Halong Seafood Export',     'SME' ,'C10','vn',      TIMESTAMP'2023-02-27 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF009','C009','Danang Tech Components',    'SME' ,'C26','VN',      TIMESTAMP'2022-10-05 09:00:00', TIMESTAMP'2026-07-01 03:00:00'),
('SF010','C010','Hue Hospitality Partners',  'SME' ,'I55','Vietnam', TIMESTAMP'2024-05-11 09:00:00', TIMESTAMP'2026-07-01 03:00:00');
-- NOTE: C099 (seen in loan_facility_raw) is deliberately missing -> orphan-key exercise

CREATE OR REPLACE TABLE nab_dev.bronze.rm_assignment_raw (
  client_id    STRING,
  rm_id        STRING,        -- use your real Databricks login email for ONE rm to test row filters!
  assigned_dt  DATE,
  _ingested_at TIMESTAMP
);

INSERT INTO nab_dev.bronze.rm_assignment_raw VALUES
('C001','rm_an@bank.vn',   DATE'2024-01-10', TIMESTAMP'2026-07-01 03:00:00'),
('C002','rm_an@bank.vn',   DATE'2024-01-10', TIMESTAMP'2026-07-01 03:00:00'),
('C003','rm_an@bank.vn',   DATE'2024-01-10', TIMESTAMP'2026-07-01 03:00:00'),
('C004','rm_an@bank.vn',   DATE'2024-01-10', TIMESTAMP'2026-07-01 03:00:00'),
('C005','rm_binh@bank.vn', DATE'2023-06-01', TIMESTAMP'2026-07-01 03:00:00'),
('C006','rm_binh@bank.vn', DATE'2023-06-01', TIMESTAMP'2026-07-01 03:00:00'),
('C007','rm_binh@bank.vn', DATE'2023-06-01', TIMESTAMP'2026-07-01 03:00:00'),
('C008','rm_chi@bank.vn',  DATE'2025-02-14', TIMESTAMP'2026-07-01 03:00:00'),
('C009','rm_chi@bank.vn',  DATE'2025-02-14', TIMESTAMP'2026-07-01 03:00:00'),
('C010','rm_chi@bank.vn',  DATE'2025-02-14', TIMESTAMP'2026-07-01 03:00:00');

-- =====================================================================
-- BONUS: policy document chunks for the context layer (Vector Search)
-- =====================================================================
CREATE OR REPLACE TABLE nab_dev.gold.policy_docs (
  chunk_id   STRING,
  doc_name   STRING,
  chunk_text STRING
) TBLPROPERTIES (delta.enableChangeDataFeed = true);  -- required by Vector Search delta sync

INSERT INTO nab_dev.gold.policy_docs VALUES
('PD001','credit_policy_v3','Credit stress definition: a client is flagged as stressed when ANY of the following holds in the current quarter: (a) internal risk grade worsened by 2 or more notches versus prior quarter-end, (b) days past due exceeds 30, or (c) revolving utilization exceeds 90 percent of committed limit.'),
('PD002','credit_policy_v3','Credit exposure is measured at borrower-group level as drawn balance plus undrawn commitment multiplied by the credit conversion factor (CCF). CCF: 0.50 for revolving facilities, 0.75 for term loans, 1.00 for overdrafts.'),
('PD003','ifrs9_staging_note','IFRS 9 staging: Stage 1 performing, Stage 2 significant increase in credit risk (SICR) including 30+ days past due backstop, Stage 3 credit-impaired including 90+ days past due. Grade migration of 2+ notches is treated as a SICR trigger.'),
('PD004','sbv_classification_note','Debt classification per SBV framework: Group 1 current, Group 2 special mention (10-90 days past due), Group 3 substandard, Group 4 doubtful, Group 5 potential loss. Classification applies at the customer level across all facilities.'),
('PD005','data_privacy_policy','Client names and national identifiers are PII. Only members of the pii_readers group may view unmasked values. All AI-generated answers must exclude unmasked PII for non-entitled users.');

-- =====================================================================
-- Quick verification
-- =====================================================================
SELECT 'loan_facility_raw' AS tbl, COUNT(*) AS rows FROM nab_dev.bronze.loan_facility_raw
UNION ALL SELECT 'client_raw',        COUNT(*) FROM nab_dev.bronze.client_raw
UNION ALL SELECT 'rm_assignment_raw', COUNT(*) FROM nab_dev.bronze.rm_assignment_raw
UNION ALL SELECT 'policy_docs',       COUNT(*) FROM nab_dev.gold.policy_docs;
-- Expected: 23 / 12 / 10 / 5
CREATE SCHEMA IF NOT EXISTS mdm_bronze;
CREATE SCHEMA IF NOT EXISTS mdm_silver;
CREATE SCHEMA IF NOT EXISTS mdm_quality;
CREATE SCHEMA IF NOT EXISTS mdm_match;
CREATE SCHEMA IF NOT EXISTS mdm_gold;
CREATE SCHEMA IF NOT EXISTS mdm_audit;
CREATE SCHEMA IF NOT EXISTS mdm_config;
CREATE SCHEMA IF NOT EXISTS mdm_lineage;

CREATE TABLE IF NOT EXISTS mdm_audit.pipeline_run (
 run_id STRING, pipeline_name STRING, source_id STRING, status STRING,
 start_time TIMESTAMP, end_time TIMESTAMP, source_count BIGINT,
 bronze_count BIGINT, silver_count BIGINT, valid_count BIGINT,
 quarantine_count BIGINT, golden_count BIGINT, error_message STRING,
 retry_number INT) USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_audit.file_history (
 source_id STRING, file_path STRING, file_name STRING, file_size BIGINT,
 file_checksum STRING, discovered_at TIMESTAMP, processing_status STRING,
 processed_run_id STRING, rows_received BIGINT, rows_rejected BIGINT)
 USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_config.dq_rule (
 rule_id STRING, entity_name STRING, rule_name STRING, rule_expression STRING,
 severity STRING, failure_action STRING, rule_version INT,
 effective_from TIMESTAMP, effective_to TIMESTAMP, active_flag BOOLEAN)
 USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_silver.customer_canonical (
 canonical_record_id STRING, source_system STRING, source_record_id STRING,
 first_name_raw STRING, first_name_std STRING, last_name_raw STRING,
 last_name_std STRING, date_of_birth DATE, email_raw STRING, email_std STRING,
 phone_raw STRING, phone_std STRING, address_raw STRING, address_std STRING,
 country_code STRING, source_updated_at TIMESTAMP, run_id STRING,
 standardization_version STRING, record_hash STRING, created_at TIMESTAMP,
 updated_at TIMESTAMP) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true);

CREATE TABLE IF NOT EXISTS mdm_quality.dq_result (
 run_id STRING, canonical_record_id STRING, rule_id STRING, rule_version INT,
 passed BOOLEAN, severity STRING, observed_value STRING, evaluated_at TIMESTAMP)
 USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_quality.customer_quarantine (
 quarantine_id STRING, canonical_record_id STRING, source_system STRING,
 source_record_id STRING, failed_rule_ids ARRAY<STRING>, original_payload STRING,
 run_id STRING, status STRING, quarantined_at TIMESTAMP, resolved_at TIMESTAMP)
 USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_match.match_decision (
 match_decision_id STRING, left_record_id STRING, right_record_id STRING,
 blocking_key STRING, email_score DECIMAL(5,4), phone_score DECIMAL(5,4),
 name_score DECIMAL(5,4), dob_score DECIMAL(5,4), address_score DECIMAL(5,4),
 overall_score DECIMAL(5,4), decision STRING, rule_version STRING,
 reviewed_by STRING, decision_timestamp TIMESTAMP) USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_gold.customer_golden (
 golden_customer_id STRING, first_name STRING, last_name STRING,
 date_of_birth DATE, email STRING, phone STRING, address STRING,
 country_code STRING, confidence_score DECIMAL(5,4), cluster_size INT,
 golden_version INT, effective_from TIMESTAMP, effective_to TIMESTAMP,
 is_current BOOLEAN, run_id STRING, created_at TIMESTAMP, updated_at TIMESTAMP)
 USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true);

CREATE TABLE IF NOT EXISTS mdm_gold.customer_xref (
 golden_customer_id STRING, canonical_record_id STRING, source_system STRING,
 source_record_id STRING, match_decision_id STRING, linked_at TIMESTAMP,
 unlinked_at TIMESTAMP, is_active BOOLEAN) USING DELTA;

CREATE TABLE IF NOT EXISTS mdm_lineage.attribute_survivorship (
 golden_customer_id STRING, attribute_name STRING, selected_value STRING,
 winning_record_id STRING, winning_source STRING, rule STRING,
 rule_version INT, confidence_score DECIMAL(5,4), decided_at TIMESTAMP)
 USING DELTA;


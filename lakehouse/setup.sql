-- One-time setup in a Databricks workspace (run in the SQL editor).
-- Databricks Free Edition's default catalog is `workspace`.
CREATE SCHEMA IF NOT EXISTS workspace.payments
  COMMENT 'Payments lakehouse for pimon (simulated SWIFT MT103 traffic)';

CREATE VOLUME IF NOT EXISTS workspace.payments.landing
  COMMENT 'Event files uploaded by lakehouse/upload.py; read by the pipeline with Auto Loader';

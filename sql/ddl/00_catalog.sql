-- The catalog of a bundle target. Normally created by `gha ensure-catalog --name <catalog>`
-- (databricks-sdk) before `databricks bundle deploy`; this is the SQL equivalent for a SQL editor.
-- Schemas and volumes inside it are bundle resources (resources/uc.yml), not DDL.
-- :catalog is a named parameter marker (Databricks SQL), e.g. gha_dev or gha_prod.
CREATE CATALOG IF NOT EXISTS IDENTIFIER(:catalog)
  COMMENT 'gha-lakehouse: GH Archive medallion lakehouse (schemas and volumes managed by the bundle)';

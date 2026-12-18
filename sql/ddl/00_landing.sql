-- Landing zone for GH Archive files (moves into the Asset Bundle in Phase 7).
-- ${catalog} is substituted by the caller; if CREATE CATALOG is not allowed on Free Edition,
-- the default `workspace` catalog with schema prefixes is used instead (ADR-0007).
CREATE CATALOG IF NOT EXISTS ${catalog}
  COMMENT 'gha-lakehouse: GH Archive medallion lakehouse';

CREATE SCHEMA IF NOT EXISTS ${catalog}.landing
  COMMENT 'Raw GH Archive hour files and per-hour manifest markers, written by gha ingest';

CREATE VOLUME IF NOT EXISTS ${catalog}.landing.gharchive
  COMMENT 'raw/date=YYYY-MM-DD/<hour>.json.gz (filtered, byte-for-byte lines), _manifest/<hour>.json, _quarantine/';

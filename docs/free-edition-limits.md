# Databricks Free Edition: verified limits

Each row records what the docs say and what we observed when we tried it. **"Tried"** is filled only from a real run, and the raw JSON reports live in `docs/probes/`, which `make probe` creates.

Primary source: [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). The page header says it was last updated on 2026-11-16, and we read it on 2026-12-18.

| Feature | Documented? (2026-12-18) | Tried? | Result | Date | Link |
|---|---|---|---|---|---|
| Compute type | Serverless only. No custom compute configurations | not yet | TODO (probe `runtime`) | | [limits][lim] |
| SQL warehouse | One warehouse, 2X-Small max | not yet | | | [limits][lim] |
| Concurrent job tasks | Max 5 per account | not yet | | | [limits][lim] |
| Lakeflow pipelines | One active pipeline per pipeline type | not yet | | | [limits][lim] |
| Daily compute quota | "Fair usage policy". Over quota, compute shuts down for the rest of the day (in extreme cases, the rest of the month). No numeric quota published. Data is kept | not yet | | | [limits][lim] |
| Outbound internet | Restricted to "a limited set of trusted domains". The domain list is not published. data.gharchive.org and pypi.org are not mentioned | not yet | TODO (probes `requests_*`, `curl_head`, `pypi_simple`, `pip_download`, `github_api`) | | [limits][lim] |
| Read an https URL with Spark | Not documented | not yet | TODO (probe `spark_read_url`, expected to fail) | | |
| Workspaces / metastores | One workspace and one metastore per account | not yet | | | [limits][lim] |
| CREATE CATALOG | Not mentioned | not yet | TODO (probe `unity_catalog`) | | |
| Volumes | Not mentioned | not yet | TODO (probe `unity_catalog`) | | |
| Custom workspace storage locations | Not supported | n/a | | | [limits][lim] |
| Account console / account-level APIs | Not available | not yet | Service principals, OAuth M2M and workload identity federation are probably unavailable. To test in Phase 7 | | [limits][lim] |
| Authentication | Email OTP, Google or Microsoft sign-in. No SSO/SCIM | n/a | | | [limits][lim] |
| Languages | R and Scala not supported (Python/SQL not listed explicitly) | not yet | | | [limits][lim] |
| Databricks Apps | Max 3 per account. Auto-stop 24 h after start/update/redeploy | not planned | | | [limits][lim] |
| AI/BI dashboards, as a bundle resource with `dataset_catalog` | Not mentioned | not yet | Definition is written and checked offline ([dashboard](dashboard.md)); to deploy with `make deploy-dev` | | |
| Warehouse named `Serverless Starter Warehouse` | Not mentioned | not yet | The bundle looks it up by name; `BUNDLE_VAR_warehouse_id` overrides it | | |
| File-arrival triggers | Not mentioned | not yet | To test in Phase 7 | | |
| SQL alerts | Not mentioned | not yet | To test in Phase 8 | | |
| System tables (`system.billing.usage`, `system.lakeflow.*`, `system.access.table_lineage`) | Not mentioned | not yet | To test in Phases 2, 7 and 8 | | |
| Serverless environment versions (jobs) | Versions 1-6; 6 (2026-09-03) is the newest, Python 3.12.3 ([release notes][env], updated 2026-12-09) | not yet | Bundle pins `environment_version: "6"` | | [env][env] |
| `databricks bundle validate` without a workspace | Not applicable (CLI behaviour) | yes (CLI 1.32.0, no credentials, dummy host) | Fails: "cannot configure default credentials". Needs real auth, so CI validates offline against `databricks bundle schema` (ADR-0007) | 2026-12-20 | |
| Bundle deploy of schemas/volumes, `CREATE CATALOG` via SDK | Not mentioned | not yet | To test with `make deploy-dev` (ADR-0007) | | |
| Job queueing, `{{job.run_id}}` in wheel parameters | Not mentioned | not yet | To test with `make run-daily-dev` (ADR-0008) | | |
| Predictive optimization on UC managed tables | Not mentioned | not yet | Phase 8 benchmark copies set auto-optimize off; whether PO runs on them (and can be disabled per schema) is to check with `DESCRIBE HISTORY` on the copies (ADR-0006) | | |
| Query history API metrics (`read_files_count`, `pruned_files_count`, `result_from_cache`) | Not mentioned | not yet | `gha benchmark` reads them per statement; to verify on the 2X-Small warehouse | | |
| `delta.targetFileSize`, `CLUSTER BY`, `OPTIMIZE ... ZORDER BY` on serverless SQL | Not mentioned | not yet | Needed by `gha benchmark --target-file-mb` (ADR-0006) | | |
| Commercial use | Non-commercial use only | n/a | Portfolio project only | | [limits][lim] |
| SLA / support | None | n/a | | | [limits][lim] |

The limitations page also links to a separate "Serverless compute limitations" page, which we have not reviewed yet. That review is a TODO for Phase 3, when the Auto Loader, Spark confs and the RDD API matter.

[lim]: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
[env]: https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/

# Databricks Free Edition: verified limits

Each row records what the docs say and what we observed when we tried it. **"Tried"** is filled only from a real run, and the raw JSON reports live in `docs/probes/`, which `make probe` creates.

Primary source: [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). The page header says it was last updated on 2026-11-16, and we read it on 2026-12-18.

| Feature | Documented? (2026-12-18) | Tried? | Result | Date | Link |
|---|---|---|---|---|---|
| Compute type | Serverless only. No custom compute configurations | yes | Probe notebook: Spark 4.2.0, Python 3.11.10, aarch64. Job tasks run on serverless as well ([probe](probes/probe-2026-12-23T075900Z.json)) | 2026-12-23 | [limits][lim] |
| SQL warehouse | One warehouse, 2X-Small max | yes | One warehouse, `2X-Small`, created with the workspace | 2026-12-23 | [limits][lim] |
| Concurrent job tasks | Max 5 per account | not yet | | | [limits][lim] |
| Lakeflow pipelines | One active pipeline per pipeline type | not yet | | | [limits][lim] |
| Daily compute quota | "Fair usage policy". Over quota, compute shuts down for the rest of the day (in extreme cases, the rest of the month). No numeric quota published. Data is kept | not yet | | | [limits][lim] |
| Outbound internet | Restricted to "a limited set of trusted domains". The domain list is not published. data.gharchive.org and pypi.org are not mentioned | yes | `data.gharchive.org`, `pypi.org` and `api.github.com` answer 200 from serverless ([ADR-0001](adr/0001-ingestion-location.md)) | 2026-12-23 | |
| Read an https URL with Spark | Not documented | yes | Fails: `FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM` | 2026-12-23 | |
| Workspaces / metastores | One workspace and one metastore per account | not yet | | | [limits][lim] |
| CREATE CATALOG | Not mentioned | yes | SQL works, both in a notebook and on the warehouse. The catalogs API (SDK) fails with `InvalidState: Metastore storage root URL does not exist. Default Storage is enabled`, so `gha ensure-catalog` falls back to SQL | 2026-12-23 | |
| Volumes | Not mentioned | yes | Managed volumes work; files are uploaded with the SDK from outside | 2026-12-23 | |
| Custom workspace storage locations | Not supported | n/a | | | [limits][lim] |
| Account console / account-level APIs | Not available | not yet | Service principals, OAuth M2M and workload identity federation are probably unavailable. To test in Phase 7 | | [limits][lim] |
| Authentication | Email OTP, Google or Microsoft sign-in. No SSO/SCIM | n/a | | | [limits][lim] |
| Languages | R and Scala not supported (Python/SQL not listed explicitly) | not yet | | | [limits][lim] |
| Databricks Apps | Max 3 per account. Auto-stop 24 h after start/update/redeploy | not planned | | | [limits][lim] |
| AI/BI dashboards, as a bundle resource with `dataset_catalog` | Not mentioned | yes | Deployed. Counters, bars, lines, heatmap and filter render; tables need spec version 2 ([dashboard](dashboard.md)) | 2026-12-23 | |
| Warehouse named `Serverless Starter Warehouse` | Not mentioned | yes | The name exists in a new workspace, the lookup works | 2026-12-23 | |
| File-arrival triggers | Not mentioned | not yet | To test in Phase 7 | | |
| SQL alerts | Not mentioned | not yet | To test in Phase 8 | | |
| System tables (`system.billing.usage`, `system.lakeflow.*`, `system.access.table_lineage`) | Not mentioned | partly | All readable. `system.lakeflow.job_run_timeline` and `system.access.table_lineage` had rows within the hour, `system.billing.usage` was still empty | 2026-12-23 | |
| Serverless environment versions (jobs) | Versions 1-6; 6 (2026-09-03) is the newest, Python 3.12.3 ([release notes][env], updated 2026-12-09) | yes | `environment_version: "6"` works for wheel tasks, Python 3.12 | 2026-12-23 | |
| `databricks bundle validate` without a workspace | Not applicable (CLI behaviour) | yes (CLI 1.32.0, no credentials, dummy host) | Fails: "cannot configure default credentials". Needs real auth, so CI validates offline against `databricks bundle schema` (ADR-0007) | 2026-12-20 | |
| Bundle deploy of schemas/volumes, `CREATE CATALOG` via SDK | Not mentioned | yes | 11 resources created. Development mode prefixes schema names even with an empty `name_prefix`; `experimental.skip_name_prefix_for_schema` turns it off ([ADR-0007](adr/0007-deployment-and-auth.md)) | 2026-12-23 | |
| Job queueing, `{{job.run_id}}` in wheel parameters | Not mentioned | partly | `{{job.run_id}}` is filled in for wheel tasks. Queueing itself was not tested | 2026-12-23 | |
| Predictive optimization on UC managed tables | Not mentioned | not yet | Phase 8 benchmark copies set auto-optimize off; whether PO runs on them (and can be disabled per schema) is to check with `DESCRIBE HISTORY` on the copies (ADR-0006) | | |
| Query history API metrics (`read_files_count`, `pruned_files_count`, `result_from_cache`) | Not mentioned | not yet | `gha benchmark` reads them per statement; to verify on the 2X-Small warehouse | | |
| `delta.targetFileSize`, `CLUSTER BY`, `OPTIMIZE ... ZORDER BY` on serverless SQL | Not mentioned | partly | `ALTER TABLE ... CLUSTER BY` works on serverless. `delta.targetFileSize` and `ZORDER` not tried yet | 2026-12-23 | |
| Commercial use | Non-commercial use only | n/a | Portfolio project only | | [limits][lim] |
| SLA / support | None | n/a | | | [limits][lim] |

## Differences between local Spark and serverless

Found on the first real runs of `gha_daily` (2026-12-23). None of them shows up in local tests, so each now has a unit test or a comment in the code.

| What | Effect | Fix |
|---|---|---|
| A wheel task that ends with `SystemExit(0)` counts as failed | Every successful Typer command failed its task | Entry point `tasks:main` returns normally |
| Spark Connect pickles the `foreachBatch` function | A captured Spark session cannot be pickled | The function uses `df.sparkSession` (found by review, before it could fail) |
| `numInputRows` in the streaming progress can be `None` | `bronze` failed after its data was committed | `None` counts as 0 |
| `SHOW TABLES` lists views, and `SHOW VIEWS IN <other catalog>.<schema>` is refused (`CROSS_CATALOG_SCHEMA_REFERENCE_NOT_SUPPORTED`) | Once `ops.v_freshness` existed, tasks succeeded but stopped writing `ops.job_runs` | Tables are listed through `information_schema.tables` |
| Auto Loader infers every nested field, in alphabetical order | `schema_matches_contract` blocked the run | The reader cuts `actor`, `repo` and `org` to the contract |

The limitations page also links to a separate "Serverless compute limitations" page, which we have not reviewed yet. That review is a TODO for Phase 3, when the Auto Loader, Spark confs and the RDD API matter.

[lim]: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
[env]: https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/

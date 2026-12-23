# Dashboard and static site

Both read gold through SQL files in git. The files name tables as `<schema>.<table>`, so the same query runs on the local lake in tests and in any catalog on Databricks.

## AI/BI dashboard "OSS Ecosystem Pulse"

| Part | Where |
|---|---|
| Datasets, one file each | [`sql/dashboard/`](../sql/dashboard/) |
| Pages and widgets | [`export/dashboard.py`](../src/gha_lakehouse/export/dashboard.py) |
| Generated definition | [`oss_ecosystem.lvdash.json`](../resources/dashboards/oss_ecosystem.lvdash.json), written by `make dashboard` |
| Bundle resource | [`oss_ecosystem.yml`](../resources/dashboards/oss_ecosystem.yml), which sets the catalog of the target |

| Page | Answers |
|---|---|
| Overview | events and bot share per day (Q7), freshness per layer |
| Trending | Q1, with daily stars of the top 8 |
| Repo drill-down | Q2, filter over the 500 most active repos |
| PR health | Q3 |
| Contributors | Q4 cohort heatmap, Q6 watchlist |
| Languages | Q5, with the share of activity that has a language at all |
| Data quality | pass rate, failed checks, rescued rows, missing hours |

The spec asks for datasets on gold only. Freshness and data quality are about the pipeline itself, so those datasets read `ops`, and two of them read `bronze`.

**What is tested without a workspace:**
- every dataset query runs on a local gold layer, and every column a widget uses exists in its dataset (`test_dashboard_and_export_queries_run`);
- the committed JSON matches the SQL, and no widgets overlap (`test_export.py`);
- the resource YAML matches the CLI schema (`make bundle-check`).

**Checked in the workspace (2026-12-23, 5 hours of data):** all seven pages open and every query runs. Counters, bars, lines, the heatmap, tables and the repo filter render. Tables need spec version 2: a version 1 table deploys without an error and then shows "Visualization has no fields selected". With one day of data a line chart is a single point, so trends still have to be looked at after the backfill. Picking a value in the repo filter was not tried.

If a widget needs fixing, fix it in the UI, export it with `databricks bundle generate dashboard --resource oss_ecosystem`, and port the change to `dashboard.py`.

The warehouse is looked up by name, `Serverless Starter Warehouse`. If it has another name, set `BUNDLE_VAR_warehouse_id`.

## Static site

[`site/`](../site/) is a React and TypeScript app built with Vite. It has no backend: it loads five small JSON files.

**Export.** The queries are in [`sql/export/`](../sql/export/), the code in [`export_static.py`](../src/gha_lakehouse/export/export_static.py).

| Command | Reads |
|---|---|
| `gha export-static --warehouse-id <id> --catalog gha_prod` | gold through the SQL warehouse |
| `gha local export-static --lake <path>` | gold of a local lake |

- Every file has a `meta` block: window, data date, days observed, sample percent, source.
- A file over 1 MB, or a column with a login, actor id or e-mail, fails the export and nothing is written.

**Current snapshot.** The committed files come from the two full days of the benchmark lake, exported on 2026-12-22:

```text
gha local reclassify-bots --lake data/bench/lake
gha local gold --lake data/bench/lake --start 2026-01-13 --end 2026-01-15 --sample-pct 100
gha local export-static --lake data/bench/lake
```

**Checks.** `npm run test:e2e` opens every page in light and dark mode, runs axe on it, and checks a 360 px wide screen. Views that need weeks of history are tested with synthetic data inside the test. Lighthouse 13.9.1 against the local build, 2026-12-22, pages Trending and Bus factor: performance 100, accessibility 100, best practices 100, SEO 91.

**Publishing.** [`pages.yml`](../.github/workflows/pages.yml) runs daily and on changes in `site/`. To turn it on:
1. In the repo settings, under Pages, set the source to GitHub Actions.
2. Set the repo variable `PAGES_ENABLED=true`. The committed snapshot is published.
3. Later, with a workspace, set `SITE_EXPORT_ENABLED=true` and `DATABRICKS_WAREHOUSE_ID`, plus `GHA_CATALOG` and `SITE_EXPORT_ENVIRONMENT` if the data is not in `gha_dev`. An environment with required reviewers makes the daily run wait for an approval.

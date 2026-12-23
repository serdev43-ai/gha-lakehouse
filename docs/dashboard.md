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
| Trending | most starred repos of the last 7 days with daily stars, and Q1 |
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

**Checked in the workspace (2026-12-23, seven days of data):**
- all seven pages open and every query runs;
- the repo filter works: the pushes, merged PRs and stars of one repo match a direct query on gold for all seven days;
- tables need spec version 2. A version 1 table deploys without an error and then shows "Visualization has no fields selected";
- weekly charts are bars, because a line through a single week is one invisible dot;
- short numbers ("1.1M") follow the browser language, and a `format` in the widget spec did not change that. The screenshots were taken with an English locale.

The velocity table on the Trending page stays empty until 35 days are loaded. The most starred repos above it need no history.

![Trending page](img/dashboard-trending.png)

Lineage, recorded by Unity Catalog without any setup:

![Lineage of fct_repo_daily_activity](img/lineage.png)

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

**Publishing.** [`pages.yml`](../.github/workflows/pages.yml) runs daily and on changes in `site/`. The site is live since 2026-12-23: <https://serdev43-ai.github.io/gha-lakehouse/>. Setup:
1. In the repo settings, under Pages, the source is GitHub Actions.
2. The repo variable `PAGES_ENABLED=true` is set, so the committed snapshot is published.
3. Still open: to publish fresh data from Databricks, set `SITE_EXPORT_ENABLED=true` and `DATABRICKS_WAREHOUSE_ID`, plus `GHA_CATALOG` and `SITE_EXPORT_ENVIRONMENT` if the data is not in `gha_dev`. An environment with required reviewers makes the daily run wait for an approval.

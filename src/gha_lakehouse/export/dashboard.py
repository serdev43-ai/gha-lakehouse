"""AI/BI dashboard "OSS Ecosystem Pulse" as code: sql/dashboard/*.sql + this layout -> .lvdash.json.

The SQL files are the source of truth, so the same queries run in the tests on the local lake.
They name tables as <schema>.<table>; the bundle resource sets the catalog (dataset_catalog).
`gha build-dashboard` writes the JSON and `--check` (a unit test) fails when it is out of date.
The JSON structure follows an exported dashboard of databricks/bundle-examples. If the dashboard is
edited in the UI, export it with `databricks bundle generate dashboard` and port the change here.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

GRID_COLUMNS = 6
BLUE = "#257de0"
ORANGE = "#f47230"

Json = dict[str, Any]


def _id(*parts: str) -> str:
    """Stable 8-hex object name, so a rebuild gives the same file."""
    return hashlib.sha256("/".join(parts).encode()).hexdigest()[:8]


@dataclass(frozen=True)
class Widget:
    x: int
    y: int
    width: int
    height: int
    body: Json

    def to_json(self, page: str) -> Json:
        name = _id(page, str(self.x), str(self.y))
        return {
            "widget": {"name": name, **self.body},
            "position": {"x": self.x, "y": self.y, "width": self.width, "height": self.height},
        }


def _query(dataset: str, fields: Sequence[tuple[str, str]], *, raw: bool) -> list[Json]:
    return [
        {
            "name": "main_query",
            "query": {
                "datasetName": dataset,
                "fields": [{"name": n, "expression": e} for n, e in fields],
                "disaggregated": raw,
            },
        }
    ]


def text(x: int, y: int, width: int, height: int, markdown: str) -> Widget:
    return Widget(x, y, width, height, {"textbox_spec": markdown})


def counter(
    x: int, y: int, dataset: str, expr: str, title: str, width: int = 2, percent: bool = False
) -> Widget:
    value: Json = {"fieldName": "value", "displayName": title}
    if percent:
        value["format"] = _number("number-percent", 1)
    spec = {
        "version": 2,
        "widgetType": "counter",
        "encodings": {"value": value},
        "frame": {"showTitle": True, "title": title},
    }
    body = {"queries": _query(dataset, [("value", expr)], raw=False), "spec": spec}
    return Widget(x, y, width, 2, body)


def chart(
    kind: str,
    x: int,
    y: int,
    width: int,
    height: int,
    dataset: str,
    title: str,
    x_field: tuple[str, str, str],
    y_field: tuple[str, str],
    color: str | None = None,
) -> Widget:
    """x_field = (column, scale type, label), y_field = (column, label); one row per mark."""
    xcol, scale, xlabel = x_field
    ycol, ylabel = y_field
    enc: Json = {
        "x": {
            "fieldName": xcol,
            "scale": {"type": scale},
            "displayName": xlabel,
            "axis": {"title": xlabel},
        },
        "y": {
            "fieldName": f"sum({ycol})",
            "scale": {"type": "quantitative"},
            "displayName": ylabel,
            "axis": {"title": ylabel},
        },
    }
    fields = [(xcol, f"`{xcol}`"), (f"sum({ycol})", f"SUM(`{ycol}`)")]
    spec: Json = {"version": 3, "widgetType": kind, "encodings": enc}
    if color:
        enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}, "displayName": color}
        fields.append((color, f"`{color}`"))
    else:
        spec["mark"] = {"colors": [BLUE]}
    spec["frame"] = {"showTitle": True, "title": title}
    return Widget(
        x, y, width, height, {"queries": _query(dataset, fields, raw=False), "spec": spec}
    )


def heatmap(
    x: int,
    y: int,
    width: int,
    height: int,
    dataset: str,
    title: str,
    cols: tuple[str, str, str],
) -> Widget:
    xcol, ycol, value = cols
    spec = {
        "version": 3,
        "widgetType": "heatmap",
        "encodings": {
            "x": {"fieldName": xcol, "scale": {"type": "categorical"}, "displayName": xcol},
            "y": {"fieldName": ycol, "scale": {"type": "categorical"}, "displayName": ycol},
            "color": {
                "fieldName": f"sum({value})",
                "scale": {"type": "quantitative"},
                "displayName": value,
            },
        },
        "frame": {"showTitle": True, "title": title},
    }
    fields = [(xcol, f"`{xcol}`"), (ycol, f"`{ycol}`"), (f"sum({value})", f"SUM(`{value}`)")]
    return Widget(
        x, y, width, height, {"queries": _query(dataset, fields, raw=False), "spec": spec}
    )


DECIMALS = {"integer": 0, "float": 2}


def _number(kind: str, places: int) -> Json:
    return {"type": kind, "decimalPlaces": {"type": "max", "places": places}}


def table(
    x: int,
    y: int,
    width: int,
    height: int,
    dataset: str,
    title: str,
    columns: Sequence[tuple[str, str, str]],
) -> Widget:
    """columns = (column, header, type) with type string | integer | float | date | boolean.

    Spec version 2: a version 1 table deploys but renders "Visualization has no fields selected".
    """
    cols: list[Json] = []
    for name, header, typ in columns:
        col: Json = {"fieldName": name, "displayName": header}
        if typ in DECIMALS:
            col["format"] = _number("number", DECIMALS[typ])
        cols.append(col)
    spec = {
        "version": 2,
        "widgetType": "table",
        "encodings": {"columns": cols},
        "frame": {"showTitle": True, "title": title},
    }
    fields = [(c, f"`{c}`") for c, _, _ in columns]
    return Widget(x, y, width, height, {"queries": _query(dataset, fields, raw=True), "spec": spec})


def field_filter(x: int, y: int, width: int, dataset: str, column: str, title: str) -> Widget:
    qname = f"{dataset}_{column}"
    query = {
        "name": qname,
        "query": {
            "datasetName": dataset,
            "fields": [
                {"name": column, "expression": f"`{column}`"},
                {
                    "name": f"{column}_associativity",
                    "expression": "COUNT_IF(`associative_filter_predicate_group`)",
                },
            ],
            "disaggregated": False,
        },
    }
    spec = {
        "version": 2,
        "widgetType": "filter-multi-select",
        "encodings": {"fields": [{"fieldName": column, "displayName": column, "queryName": qname}]},
        "frame": {"showTitle": True, "title": title},
    }
    return Widget(x, y, width, 1, {"queries": [query], "spec": spec})


DAY = ("event_date", "temporal", "Day")
# Weekly charts are bars on a categorical axis: a line through a single week is one invisible dot.
WEEK = ("week", "categorical", "Week")

PAGES: dict[str, list[Widget]] = {
    "Overview": [
        text(
            0,
            0,
            6,
            1,
            "GitHub public events (GH Archive), repo-hash sample. Human metrics "
            "exclude bots; the sample percent is in the project README.",
        ),
        counter(0, 1, "overview_daily", "SUM(`events`)", "Events in the window"),
        counter(2, 1, "overview_daily", "MAX(`active_repos`)", "Active repos, best day"),
        counter(
            4, 1, "overview_daily", "SUM(`bot_events`) / SUM(`events`)", "Bot share", percent=True
        ),
        chart("line", 0, 3, 3, 6, "overview_daily", "Events per day", DAY, ("events", "Events")),
        chart(
            "line", 3, 3, 3, 6, "overview_daily", "Bot share per day", DAY, ("bot_share", "Share")
        ),
        table(
            0,
            9,
            6,
            4,
            "freshness",
            "Freshness per layer",
            [
                ("layer", "Layer", "string"),
                ("max_event_time", "Newest event", "date"),
                ("last_success", "Last successful load", "date"),
                ("load_lag_hours", "Load lag, h", "float"),
                ("sla_hours", "SLA, h", "integer"),
                ("is_stale", "Stale", "boolean"),
            ],
        ),
    ],
    "Trending": [
        table(
            0,
            0,
            3,
            9,
            "trending_top_starred",
            "Most starred repos, last 7 days",
            [
                ("repo_name", "Repo", "string"),
                ("stars", "Stars", "integer"),
                ("forks", "Forks", "integer"),
                ("prs_opened", "PRs opened", "integer"),
                ("issues_opened", "Issues opened", "integer"),
            ],
        ),
        chart(
            "line",
            3,
            0,
            3,
            9,
            "trending_daily_stars",
            "Daily stars of the top 8",
            DAY,
            ("stars", "Stars"),
            color="repo_name",
        ),
        table(
            0,
            9,
            6,
            7,
            "trending_repos",
            "Q1: star velocity, last 7 days vs the 7 before (needs 35 days of data)",
            [
                ("rank", "#", "integer"),
                ("repo_name", "Repo", "string"),
                ("stars_7d", "Stars 7d", "integer"),
                ("stars_prev_7d", "Previous 7d", "integer"),
                ("velocity", "Velocity", "integer"),
                ("z_score", "z-score", "float"),
            ],
        ),
    ],
    "Repo drill-down": [
        field_filter(0, 0, 3, "repo_daily", "repo_name", "Repo (500 most active)"),
        chart("bar", 0, 1, 3, 6, "repo_daily", "Q2: pushes per day", DAY, ("pushes", "Pushes")),
        chart("bar", 3, 1, 3, 6, "repo_daily", "PRs merged per day", DAY, ("prs_merged", "PRs")),
        chart("bar", 0, 7, 3, 6, "repo_daily", "Stars per day", DAY, ("stars", "Stars")),
        table(
            3,
            7,
            3,
            6,
            "repo_daily",
            "Daily activity",
            [
                ("repo_name", "Repo", "string"),
                ("event_date", "Day", "date"),
                ("prs_opened", "PRs opened", "integer"),
                ("issues_opened", "Issues opened", "integer"),
                ("issues_closed", "Issues closed", "integer"),
                ("forks", "Forks", "integer"),
                ("unique_human_actors", "People", "integer"),
            ],
        ),
    ],
    "PR health": [
        chart(
            "bar",
            0,
            0,
            3,
            6,
            "pr_merge_weekly",
            "Q3: median hours to merge",
            WEEK,
            ("median_hours", "Hours"),
        ),
        chart(
            "bar",
            3,
            0,
            3,
            6,
            "pr_merge_weekly",
            "Q3: p90 hours to merge",
            WEEK,
            ("p90_hours", "Hours"),
        ),
        table(
            0,
            6,
            6,
            8,
            "pr_merge_repos",
            "Repos with 10+ merged PRs in the latest week",
            [
                ("repo_name", "Repo", "string"),
                ("n_merged", "Merged PRs", "integer"),
                ("median_hours", "Median, h", "float"),
                ("p90_hours", "p90, h", "float"),
            ],
        ),
    ],
    "Contributors": [
        heatmap(
            0,
            0,
            6,
            6,
            "cohorts_global",
            "Q4: share of a monthly cohort still contributing",
            ("months_since_first", "cohort", "rate"),
        ),
        table(
            0,
            6,
            6,
            8,
            "bus_factor_watchlist",
            "Q6: active repos where one or two people do half of the work",
            [
                ("repo_name", "Repo", "string"),
                ("bus_factor", "Bus factor", "integer"),
                ("top_contributor_share", "Top contributor share", "float"),
                ("human_contributors", "People", "integer"),
                ("contributions", "Contributions", "integer"),
            ],
        ),
    ],
    "Languages": [
        chart(
            "bar",
            0,
            0,
            6,
            7,
            "language_weekly",
            "Q5: weekly share among repos with a known language",
            WEEK,
            ("share_of_known", "Share"),
            color="language",
        ),
        table(
            0,
            7,
            6,
            6,
            "language_weekly",
            "Weekly numbers (known share = how much activity has a language at all)",
            [
                ("week", "Week", "date"),
                ("language", "Language", "string"),
                ("events", "Human events", "integer"),
                ("repos", "Repos", "integer"),
                ("share_of_known", "Share", "float"),
                ("known_share", "Known share", "float"),
            ],
        ),
    ],
    "Data quality": [
        chart(
            "line",
            0,
            0,
            3,
            6,
            "dq_pass_rate_daily",
            "Pass rate per layer",
            ("day", "temporal", "Day"),
            ("pass_rate", "Pass rate"),
            color="layer",
        ),
        chart(
            "bar",
            3,
            0,
            3,
            6,
            "dq_rescued_rate_hourly",
            "Rows with rescued data per landed hour",
            ("hour", "categorical", "Hour"),
            ("rescued_rows", "Rows"),
        ),
        table(
            0,
            6,
            4,
            6,
            "dq_failing_checks",
            "Failed checks of the latest run",
            [
                ("layer", "Layer", "string"),
                ("table", "Table", "string"),
                ("check", "Check", "string"),
                ("severity", "Severity", "string"),
                ("details", "Details", "string"),
            ],
        ),
        table(
            4, 6, 2, 6, "dq_missing_hours", "Missing hours", [("missing_hour", "Hour", "string")]
        ),
    ],
}


def load_datasets(sql_dir: str | Path) -> dict[str, str]:
    return {p.stem: p.read_text().strip() for p in sorted(Path(sql_dir).glob("*.sql"))}


def build_dashboard(datasets: dict[str, str]) -> Json:
    pages = [
        {
            "name": _id(title),
            "displayName": title,
            "layout": [w.to_json(title) for w in widgets],
        }
        for title, widgets in PAGES.items()
    ]
    return {
        "datasets": [{"name": n, "displayName": n, "query": q} for n, q in datasets.items()],
        "pages": pages,
    }


def render(sql_dir: str | Path) -> str:
    return json.dumps(build_dashboard(load_datasets(sql_dir)), indent=2, ensure_ascii=False) + "\n"

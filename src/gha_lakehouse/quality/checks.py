"""Data-quality checks: small functions DataFrame(s) -> CheckResult.

Each check computes one observed number with a single aggregation and compares it with a
threshold. Checks never raise on bad data; the runner decides what a failure means (severity).
Statuses: pass | fail | skip (not enough data to judge, e.g. no anomaly baseline yet).
"""

from __future__ import annotations

import statistics
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

Severity = Literal["warn", "error"]
Status = Literal["pass", "fail", "skip"]
MAD_SCALE = 1.4826  # makes the MAD comparable to a standard deviation for normal data


@dataclass(frozen=True)
class CheckResult:
    table: str
    check: str
    severity: Severity
    status: Status
    observed: float | None
    threshold: str
    details: str = ""

    @property
    def blocking(self) -> bool:
        return self.status == "fail" and self.severity == "error"


def _result(
    table: str,
    check: str,
    severity: Severity,
    ok: bool,
    observed: float | None,
    threshold: str,
    details: str = "",
) -> CheckResult:
    return CheckResult(
        table, check, severity, "pass" if ok else "fail", observed, threshold, details
    )


def not_null(df: DataFrame, table: str, column: str, severity: Severity = "error") -> CheckResult:
    from pyspark.sql import functions as F

    nulls = df.where(F.col(column).isNull()).count()
    return _result(table, f"not_null:{column}", severity, nulls == 0, float(nulls), "0 nulls")


def unique(
    df: DataFrame, table: str, keys: Sequence[str], severity: Severity = "error"
) -> CheckResult:
    from pyspark.sql import functions as F

    dupes = df.groupBy(*keys).count().where(F.col("count") > 1)
    n = dupes.count()
    sample = ", ".join(str(tuple(r)[:-1]) for r in dupes.limit(3).collect()) if n else ""
    return _result(
        table,
        f"unique:{','.join(keys)}",
        severity,
        n == 0,
        float(n),
        "0 duplicate keys",
        f"e.g. {sample}" if sample else "",
    )


def accepted_values(
    df: DataFrame, table: str, column: str, values: Iterable[str], severity: Severity = "error"
) -> CheckResult:
    from pyspark.sql import functions as F

    allowed = sorted(values)
    bad = df.where(F.col(column).isNotNull() & ~F.col(column).isin(allowed))
    n = bad.count()
    sample = [r[0] for r in bad.select(column).distinct().limit(5).collect()] if n else []
    return _result(
        table,
        f"accepted_values:{column}",
        severity,
        n == 0,
        float(n),
        f"in {allowed}",
        f"unexpected {sample}" if sample else "",
    )


def row_count_between(
    df: DataFrame,
    table: str,
    min_rows: int,
    max_rows: int | None = None,
    severity: Severity = "error",
) -> CheckResult:
    n = df.count()
    ok = n >= min_rows and (max_rows is None or n <= max_rows)
    return _result(
        table,
        "row_count_between",
        severity,
        ok,
        float(n),
        f"[{min_rows}, {max_rows if max_rows is not None else 'inf'}]",
    )


def freshness(
    df: DataFrame,
    table: str,
    expr: str,
    reference: datetime,
    max_age_hours: float,
    severity: Severity = "warn",
) -> CheckResult:
    """max(expr) (a timestamp SQL expression) must be within max_age_hours of `reference`: now in
    prod, the window end in backfills. Observed = age in hours; an empty table fails."""
    from pyspark.sql import functions as F

    latest = df.agg(F.max(F.expr(expr))).first()
    if latest is None or latest[0] is None:
        return _result(
            table, f"freshness:{expr}", severity, False, None, f"<= {max_age_hours} h", "no rows"
        )
    age = (reference - latest[0]).total_seconds() / 3600
    return _result(
        table,
        f"freshness:{expr}",
        severity,
        age <= max_age_hours,
        round(age, 2),
        f"<= {max_age_hours} h",
        f"latest {latest[0]} vs reference {reference}",
    )


def referential(
    child: DataFrame,
    table: str,
    parent: DataFrame,
    parent_name: str,
    keys: Sequence[str],
    severity: Severity = "error",
) -> CheckResult:
    """Every non-null key of `child` exists in `parent`."""
    from pyspark.sql import functions as F

    cond = F.lit(True)
    for k in keys:
        cond = cond & F.col(k).isNotNull()
    orphans = (
        child.where(cond)
        .select(*keys)
        .distinct()
        .join(parent.select(*keys).distinct(), list(keys), "left_anti")
    )
    n = orphans.count()
    return _result(
        table,
        f"referential:{','.join(keys)}->{parent_name}",
        severity,
        n == 0,
        float(n),
        "0 orphan keys",
    )


def reconcile(
    left: DataFrame,
    right: DataFrame,
    table: str,
    name: str,
    keys: Sequence[str],
    value: str,
    severity: Severity = "error",
) -> CheckResult:
    """Per key, left.value == right.value (missing side counts as 0). Observed = mismatched keys.

    Both inputs are already aggregated to (keys..., value)."""
    from pyspark.sql import functions as F

    j = left.select(*keys, F.col(value).alias("l")).join(
        right.select(*keys, F.col(value).alias("r")), list(keys), "full_outer"
    )
    bad = j.where(F.coalesce("l", F.lit(0)) != F.coalesce("r", F.lit(0)))
    n = bad.count()
    sample = [tuple(r) for r in bad.orderBy(*keys).limit(3).collect()] if n else []
    return _result(
        table,
        f"reconcile:{name}",
        severity,
        n == 0,
        float(n),
        "0 mismatched keys",
        f"e.g. (keys, left, right) {sample}" if sample else "",
    )


def rate_below(
    df: DataFrame,
    table: str,
    name: str,
    condition: str,
    max_rate: float,
    severity: Severity = "warn",
) -> CheckResult:
    """Share of rows matching a SQL condition (e.g. `_rescued_data IS NOT NULL`)."""
    from pyspark.sql import functions as F

    row = df.agg(F.count("*").alias("n"), F.sum(F.expr(condition).cast("int")).alias("k")).first()
    n = int(row["n"]) if row else 0
    k = int(row["k"] or 0) if row else 0
    rate = k / n if n else 0.0
    return _result(
        table,
        f"rate_below:{name}",
        severity,
        rate <= max_rate,
        round(rate, 6),
        f"<= {max_rate}",
        f"{k} of {n} rows",
    )


def hourly_anomalies(
    counts: dict[datetime, int],
    table: str,
    evaluate: Sequence[datetime],
    k: float = 4.0,
    baseline_days: int = 7,
    min_baseline_hours: int = 24,
    severity: Severity = "warn",
) -> CheckResult:
    """Robust anomaly check on hourly row counts.

    Baseline = counts of the `baseline_days` before the first evaluated hour; an evaluated hour
    is anomalous when |x - median| > k * 1.4826 * MAD, and missing when it has no rows at all.
    Observed = anomalous + missing hours. Skips when the baseline is too short.
    """
    if not evaluate:
        return CheckResult(table, "anomaly:hourly_rows", severity, "skip", None, "", "no hours")
    start = min(evaluate)
    base = [v for h, v in counts.items() if start - timedelta(days=baseline_days) <= h < start]
    missing = [h for h in evaluate if counts.get(h, 0) == 0]
    if len(base) < min_baseline_hours:
        status: Status = "fail" if missing else "skip"
        return CheckResult(
            table,
            "anomaly:hourly_rows",
            severity,
            status,
            float(len(missing)),
            f">= {min_baseline_hours} baseline hours",
            f"baseline has {len(base)} hours; missing {[_h(m) for m in missing][:5]}",
        )
    med = statistics.median(base)
    mad = statistics.median(abs(v - med) for v in base) * MAD_SCALE
    band = k * mad if mad > 0 else 0.5 * med  # a flat baseline still tolerates +-50 %
    odd = [h for h in evaluate if h not in missing and abs(counts.get(h, 0) - med) > band]
    return _result(
        table,
        "anomaly:hourly_rows",
        severity,
        not odd and not missing,
        float(len(odd) + len(missing)),
        f"|x - {med:.0f}| <= {band:.0f}",
        f"anomalous {[_h(h) for h in odd][:5]} missing {[_h(h) for h in missing][:5]}",
    )


def _h(h: datetime) -> str:
    return f"{h:%Y-%m-%d}-{h.hour}"

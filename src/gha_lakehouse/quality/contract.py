"""Load YAML data contracts and turn them into checks.

A contract states columns (Spark simpleString types), nullability, accepted values, primary key,
freshness SLA, owner and grain. `contract_checks` derives: schema match, not_null per
non-nullable column, unique on the primary key, accepted_values, freshness.
"""

from __future__ import annotations

from datetime import datetime
from importlib import resources
from typing import TYPE_CHECKING

import yaml
from pydantic import BaseModel, Field

from gha_lakehouse.quality import checks
from gha_lakehouse.quality.checks import CheckResult, Severity

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class Column(BaseModel):
    name: str
    type: str
    nullable: bool = True
    accepted_values: list[str] | None = None
    accepted_severity: Severity = "error"


class Freshness(BaseModel):
    expr: str
    max_age_hours: float
    severity: Severity = "warn"


class Contract(BaseModel):
    table: str  # <schema>.<name>, catalog-free
    owner: str
    grain: str
    primary_key: list[str] = Field(default_factory=list)
    freshness: Freshness | None = None
    columns: list[Column]

    @property
    def schema_name(self) -> str:
        return self.table.split(".")[0]

    @property
    def name(self) -> str:
        return self.table.split(".")[1]


def load_contract(table: str) -> Contract:
    text = resources.files("gha_lakehouse.quality.contracts").joinpath(f"{table}.yml").read_text()
    return Contract.model_validate(yaml.safe_load(text))


def available_contracts() -> list[str]:
    root = resources.files("gha_lakehouse.quality.contracts")
    return sorted(p.name.removesuffix(".yml") for p in root.iterdir() if p.name.endswith(".yml"))


def schema_diff(df: DataFrame, contract: Contract) -> list[str]:
    """Human-readable differences between a DataFrame schema and the contract (order-free)."""
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    wanted = {c.name: c.type for c in contract.columns}
    diffs = [f"missing {n} {t}" for n, t in wanted.items() if n not in actual]
    diffs += [f"unexpected {n} {t}" for n, t in actual.items() if n not in wanted]
    diffs += [
        f"type {n}: {actual[n]} != {t}" for n, t in wanted.items() if n in actual and actual[n] != t
    ]
    return sorted(diffs)


def schema_matches(df: DataFrame, contract: Contract) -> CheckResult:
    diffs = schema_diff(df, contract)
    return CheckResult(
        contract.table,
        "schema_matches_contract",
        "error",
        "fail" if diffs else "pass",
        float(len(diffs)),
        "0 differences",
        "; ".join(diffs[:10]),
    )


def contract_checks(df: DataFrame, contract: Contract, reference: datetime) -> list[CheckResult]:
    t = contract.table
    results = [schema_matches(df, contract)]
    if results[0].status == "fail":
        return results  # column checks on a broken schema only add noise
    for c in contract.columns:
        if not c.nullable:
            results.append(checks.not_null(df, t, c.name))
        if c.accepted_values:
            results.append(
                checks.accepted_values(df, t, c.name, c.accepted_values, c.accepted_severity)
            )
    if contract.primary_key:
        results.append(checks.unique(df, t, contract.primary_key))
    if contract.freshness:
        f = contract.freshness
        results.append(checks.freshness(df, t, f.expr, reference, f.max_age_hours, f.severity))
    return results

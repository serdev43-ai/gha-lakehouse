"""Asset bundle checks that need no workspace.

`databricks bundle validate` needs real credentials (CLI 1.32.0 fails with "cannot configure
default credentials" for a host without auth), so offline we
1) validate every bundle YAML file against the JSON schema printed by `databricks bundle schema`
   (skipped when the CLI is not installed), and
2) check the job DAGs against the code: every task calls a real `gha-task` command with options
   it accepts, dependencies exist, and every DQ task gates the next layer.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

pytestmark = pytest.mark.unit
ROOT = Path(__file__).parents[2]
BUNDLE_FILES = [ROOT / "databricks.yml", *sorted((ROOT / "resources").rglob("*.yml"))]
JOBS = {
    p.stem: yaml.safe_load(p.read_text())["resources"]["jobs"][p.stem]
    for p in sorted((ROOT / "resources" / "jobs").glob("*.yml"))
}


@pytest.fixture(scope="module")
def bundle_schema() -> dict[str, Any]:
    cli = shutil.which("databricks")
    if cli is None:
        pytest.skip("Databricks CLI not installed")
    out = subprocess.run([cli, "bundle", "schema"], check=True, capture_output=True, text=True)
    # The schema's interpolation patterns use Go/RE2 Unicode classes, which Python's `re` lacks:
    # \p{L} (letter) -> [^\W\d_], [\p{L}\p{N}] (letter or digit) -> [^\W_].
    text = out.stdout.replace(r"[\\p{L}\\p{N}]", r"[^\\W_]").replace(r"\\p{L}", r"[^\\W\\d_]")
    schema: dict[str, Any] = json.loads(text)
    return schema


@pytest.mark.parametrize("path", BUNDLE_FILES, ids=lambda p: str(p.relative_to(ROOT)))
def test_bundle_file_matches_cli_schema(path: Path, bundle_schema: dict[str, Any]) -> None:
    from jsonschema import Draft202012Validator

    doc = yaml.safe_load(path.read_text())
    errors = sorted(Draft202012Validator(bundle_schema).iter_errors(doc), key=str)
    assert not errors, "\n".join(f"{list(e.absolute_path)}: {e.message[:300]}" for e in errors)


def test_bundle_has_targets_and_includes_all_resource_files() -> None:
    root = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert root["targets"]["dev"]["mode"] == "development" and root["targets"]["dev"]["default"]
    assert root["targets"]["prod"]["mode"] == "production"
    assert (
        root["targets"]["dev"]["variables"]["catalog"]
        != root["targets"]["prod"]["variables"]["catalog"]
    )
    included = {str(p.relative_to(ROOT)) for g in root["include"] for p in ROOT.glob(g)}
    assert included == {str(p.relative_to(ROOT)) for p in BUNDLE_FILES[1:]}


def _commands() -> dict[str, set[str]]:
    """gha-task command name -> its option flags (from the Typer app itself)."""
    from typer.main import get_command

    from gha_lakehouse.tasks import app

    group = get_command(app)
    return {
        name: {opt for p in cmd.params for opt in getattr(p, "opts", [])}
        for name, cmd in group.commands.items()  # type: ignore[attr-defined]
    }


@pytest.mark.parametrize("job", sorted(JOBS))
def test_job_tasks_call_real_commands(job: str) -> None:
    commands = _commands()
    spec = JOBS[job]
    keys = {t["task_key"] for t in spec["tasks"]}
    env_keys = {e["environment_key"] for e in spec["environments"]}
    assert spec["max_concurrent_runs"] == 1 and spec["queue"]["enabled"]
    for t in spec["tasks"]:
        wheel = t["python_wheel_task"]
        assert (wheel["package_name"], wheel["entry_point"]) == ("gha_lakehouse", "gha-task")
        cmd, *args = wheel["parameters"]
        assert cmd in commands, f"{job}.{t['task_key']}: unknown command {cmd}"
        flags = {a for a in args if a.startswith("--")}
        assert flags <= commands[cmd], f"{job}.{t['task_key']}: {flags - commands[cmd]}"
        assert "--catalog" in flags and t["environment_key"] in env_keys
        assert {d["task_key"] for d in t.get("depends_on", [])} <= keys


@pytest.mark.parametrize("job", ["gha_daily", "gha_backfill"])
def test_dq_gates_every_layer(job: str) -> None:
    tasks = {t["task_key"]: t for t in JOBS[job]["tasks"]}

    def deps(key: str) -> set[str]:
        return {d["task_key"] for d in tasks[key].get("depends_on", [])}

    assert deps("silver") == {"dq_bronze"} and deps("gold") == {"dq_silver"}
    for layer in ("bronze", "silver", "gold"):
        dq = tasks[f"dq_{layer}"]
        assert deps(f"dq_{layer}") == {layer} and dq["max_retries"] == 0  # data, not flakiness
        assert dq["python_wheel_task"]["parameters"][-2:] in (["--layer", layer],) or (
            "--reference" in dq["python_wheel_task"]["parameters"]
        )


def test_wheel_contains_entry_point_and_contracts(tmp_path: Path) -> None:
    import zipfile

    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv not installed")
    subprocess.run([uv, "build", "--wheel", "-q", "-o", str(tmp_path)], check=True, cwd=ROOT)
    (wheel,) = tmp_path.glob("gha_lakehouse-*-py3-none-any.whl")  # pure Python: any CPU arch
    names = zipfile.ZipFile(wheel).namelist()
    assert "gha_lakehouse/quality/contracts/silver.events_core.yml" in names
    assert "gha_lakehouse/silver/seeds/known_bots.csv" in names
    entry = next(n for n in names if n.endswith("entry_points.txt"))
    assert "gha-task = gha_lakehouse.tasks:main" in zipfile.ZipFile(wheel).read(entry).decode()


def test_schema_rejects_a_misspelled_field(bundle_schema: dict[str, Any]) -> None:
    """Guards the guard: the offline validation must catch typos and wrong types."""
    from jsonschema import Draft202012Validator

    v = Draft202012Validator(bundle_schema)
    doc = yaml.safe_load((ROOT / "resources" / "jobs" / "gha_daily.yml").read_text())
    task = doc["resources"]["jobs"]["gha_daily"]["tasks"][0]
    assert not list(v.iter_errors(doc))
    task["max_retry"] = 2  # typo of max_retries
    assert list(v.iter_errors(doc))
    del task["max_retry"]
    task["timeout_seconds"] = "one hour"  # neither an int nor a ${...} reference
    assert list(v.iter_errors(doc))


def test_development_mode_keeps_plain_schema_names() -> None:
    """The code addresses <catalog>.<schema>; an empty presets.name_prefix is ignored by the CLI."""
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert bundle["experimental"]["skip_name_prefix_for_schema"] is True

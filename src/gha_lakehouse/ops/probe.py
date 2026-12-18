"""Run the Free Edition probe notebook as a one-time serverless job run and save its JSON report.

Uses databricks-sdk so the probe is reproducible from the command line (`gha probe`).
The workspace URL is not written to the report (the repo is public).
"""

from __future__ import annotations

import base64
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import structlog

log = structlog.get_logger(__name__)

NOTEBOOK_SRC = Path("notebooks/00_probe_direct_download.py")


def run_probe(out_dir: Path, *, timeout_s: int = 1200) -> dict[str, Any]:
    """Import the probe notebook, run it once on serverless, save and return its report."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service import jobs
    from databricks.sdk.service.workspace import ImportFormat, Language

    w = WorkspaceClient()
    me = w.current_user.me()
    target = f"/Users/{me.user_name}/gha-lakehouse/00_probe_direct_download"
    w.workspace.mkdirs(str(Path(target).parent))
    w.workspace.import_(
        path=target,
        content=base64.b64encode(NOTEBOOK_SRC.read_bytes()).decode(),
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )
    log.info("probe.imported", path=target)

    started = time.monotonic()
    # No cluster spec: on Free Edition the task runs on serverless compute.
    waiter = w.jobs.submit(
        run_name="gha-lakehouse probe: direct download",
        tasks=[
            jobs.SubmitTask(task_key="probe", notebook_task=jobs.NotebookTask(notebook_path=target))
        ],
    )
    run = waiter.result(timeout=timedelta(seconds=timeout_s))
    task_run_id = run.tasks[0].run_id if run.tasks else run.run_id
    if task_run_id is None:
        raise RuntimeError("submitted run has no run id")
    output = w.jobs.get_run_output(task_run_id)
    raw = output.notebook_output.result if output.notebook_output else None
    report: dict[str, Any] = json.loads(raw) if raw else {"error": output.error}
    report["_job"] = {
        "run_id": run.run_id,
        "state": str(run.state.result_state) if run.state else None,
        "wall_seconds": round(time.monotonic() - started, 1),
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H%M%SZ")
    path = out_dir / f"probe-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, default=str) + "\n")
    log.info("probe.saved", path=str(path), state=report["_job"]["state"])
    return report

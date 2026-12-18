# Databricks notebook source
# MAGIC %md
# MAGIC # Probe: can serverless compute on Free Edition reach GH Archive directly?
# MAGIC
# MAGIC Decides ADR-0001 (ingestion location). Every probe is wrapped so one failure does not stop
# MAGIC the others; the notebook exits with a JSON report that `gha probe` stores in
# MAGIC `docs/probes/`. Run it with `make probe`, not by clicking, so the result is reproducible.

# COMMAND ----------

import json
import platform
import subprocess
import sys
import time
import traceback

URL = "https://data.gharchive.org/2024-01-01-15.json.gz"
UA = "gha-lakehouse/0.1 (portfolio data pipeline; probe)"
report: dict[str, object] = {"started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}


def probe(name):
    def wrap(fn):
        t0 = time.monotonic()
        try:
            result = {"ok": True, "result": fn()}
        except Exception as exc:  # noqa: BLE001 - we want every error recorded
            result = {
                "ok": False,
                "error_type": type(exc).__name__,
                "error": str(exc)[:600],
                "trace_tail": traceback.format_exc().splitlines()[-3:],
            }
        result["seconds"] = round(time.monotonic() - t0, 2)
        report[name] = result
        print(name, json.dumps(result, default=str)[:800])
        return fn

    return wrap


# COMMAND ----------


@probe("runtime")
def _():
    return {
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "spark": spark.version,  # noqa: F821 - provided by Databricks
    }


# COMMAND ----------


@probe("requests_head")
def _():
    import requests

    r = requests.head(URL, headers={"User-Agent": UA}, timeout=20, allow_redirects=True)
    return {"status": r.status_code, "content_length": r.headers.get("Content-Length"),
            "etag": r.headers.get("ETag"), "last_modified": r.headers.get("Last-Modified")}


@probe("requests_get_1mb")
def _():
    import requests

    with requests.get(URL, headers={"User-Agent": UA}, timeout=30, stream=True) as r:
        got = 0
        for chunk in r.iter_content(1 << 16):
            got += len(chunk)
            if got >= 1 << 20:
                break
        return {"status": r.status_code, "bytes_read": got}


# COMMAND ----------


@probe("curl_head")
def _():
    out = subprocess.run(
        ["curl", "-sS", "-I", "-m", "20", "-A", UA, URL],
        capture_output=True, text=True, timeout=30, check=False,
    )
    return {"returncode": out.returncode, "stdout_head": out.stdout[:300], "stderr": out.stderr[:300]}


# COMMAND ----------


@probe("spark_read_url")
def _():
    # Expected to fail: Spark has no https filesystem by default.
    return {"rows": spark.read.json(URL).limit(1).count()}  # noqa: F821


# COMMAND ----------


@probe("pypi_simple")
def _():
    import requests

    r = requests.get("https://pypi.org/simple/six/", headers={"User-Agent": UA}, timeout=20)
    return {"status": r.status_code}


@probe("pip_download")
def _():
    out = subprocess.run(
        [sys.executable, "-m", "pip", "download", "--no-deps", "-q", "-d", "/tmp/pipprobe", "six"],
        capture_output=True, text=True, timeout=120, check=False,
    )
    return {"returncode": out.returncode, "stderr_tail": out.stderr[-300:]}


@probe("github_api")
def _():
    import requests

    r = requests.get("https://api.github.com/rate_limit", headers={"User-Agent": UA}, timeout=20)
    return {"status": r.status_code}


# COMMAND ----------


@probe("unity_catalog")
def _():
    sql = spark.sql  # noqa: F821
    found = {"current_catalog": sql("SELECT current_catalog()").first()[0],
             "catalogs": [r[0] for r in sql("SHOW CATALOGS").collect()]}
    try:
        sql("CREATE CATALOG IF NOT EXISTS gha_probe_tmp")
        found["create_catalog"] = "ok"
        sql("CREATE SCHEMA IF NOT EXISTS gha_probe_tmp.s")
        sql("CREATE VOLUME IF NOT EXISTS gha_probe_tmp.s.v")
        found["create_volume"] = "ok"
        sql("DROP CATALOG gha_probe_tmp CASCADE")
        found["drop_catalog"] = "ok"
    except Exception as exc:  # noqa: BLE001
        found["create_catalog_error"] = f"{type(exc).__name__}: {str(exc)[:400]}"
    return found


# COMMAND ----------

report["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
dbutils.notebook.exit(json.dumps(report, default=str))  # noqa: F821

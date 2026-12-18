"""Downloader retries, 404 handling and gzip integrity (mocked HTTP with respx)."""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

import httpx
import pytest
import respx

from gha_lakehouse.ingest.downloader import CorruptGzipError, RetryableHTTPError, download_hour
from tests.unit.helpers import event, gz_lines

pytestmark = pytest.mark.unit
HOUR = "2024-01-01-15"
URL = "https://data.gharchive.org/2024-01-01-15.json.gz"
BODY = gz_lines([event(i, i) for i in range(10)])


def run(dest: Path, attempts: int = 4):  # type: ignore[no-untyped-def]
    async def go():  # type: ignore[no-untyped-def]
        async with httpx.AsyncClient() as client:
            return await download_hour(
                client, HOUR, dest, max_attempts=attempts, wait_initial=0.001, wait_max=0.002
            )

    return asyncio.run(go())


@respx.mock
def test_retries_5xx_then_succeeds(tmp_path: Path) -> None:
    route = respx.get(URL).mock(
        side_effect=[
            httpx.Response(503),
            httpx.ConnectError("reset"),
            httpx.Response(200, content=BODY, headers={"ETag": '"abc"'}),
        ]
    )
    res = run(tmp_path / "f.gz")
    assert route.call_count == 3
    assert (res.status, res.attempts, res.etag) == ("ok", 3, '"abc"')
    assert res.sha256 == hashlib.sha256(BODY).hexdigest() and res.size == len(BODY)


@respx.mock
def test_404_is_missing_upstream_without_retry(tmp_path: Path) -> None:
    route = respx.get(URL).mock(return_value=httpx.Response(404))
    res = run(tmp_path / "f.gz")
    assert route.call_count == 1
    assert res.status == "missing_upstream" and not (tmp_path / "f.gz").exists()


@respx.mock
def test_truncated_gzip_is_retried(tmp_path: Path) -> None:
    route = respx.get(URL).mock(
        side_effect=[httpx.Response(200, content=BODY[:-20]), httpx.Response(200, content=BODY)]
    )
    assert run(tmp_path / "f.gz").status == "ok"
    assert route.call_count == 2


@respx.mock
def test_gives_up_after_max_attempts(tmp_path: Path) -> None:
    respx.get(URL).mock(return_value=httpx.Response(500))
    with pytest.raises(RetryableHTTPError):
        run(tmp_path / "f.gz", attempts=3)


@respx.mock
def test_persistent_corruption_raises(tmp_path: Path) -> None:
    respx.get(URL).mock(return_value=httpx.Response(200, content=b"not gzip at all"))
    with pytest.raises(CorruptGzipError):
        run(tmp_path / "f.gz", attempts=2)


@respx.mock
def test_403_is_not_retried(tmp_path: Path) -> None:
    route = respx.get(URL).mock(return_value=httpx.Response(403))
    with pytest.raises(httpx.HTTPStatusError):
        run(tmp_path / "f.gz")
    assert route.call_count == 1

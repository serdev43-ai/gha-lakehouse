"""Streaming GH Archive downloader.

- Streams to a temp file (hour files are ~100+ MB compressed, never held in memory).
- Retries 5xx / 429 / timeouts / connection resets with exponential backoff + jitter (tenacity),
  and also a truncated/corrupt gzip (a broken transfer).
- 404 is not an error: GH Archive has real gaps, so the result is `missing_upstream`.
- Records sha256 + byte size of the original file and ETag / Last-Modified when present.
  GH Archive publishes no checksums, so our sha256 is for audit/reproducibility, not for
  verifying the upstream file.
"""

from __future__ import annotations

import gzip
import hashlib
import zlib
from dataclasses import dataclass
from pathlib import Path

import httpx
import structlog
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from gha_lakehouse.ingest.hours import url_for

log = structlog.get_logger(__name__)

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class RetryableHTTPError(Exception):
    def __init__(self, status: int, url: str) -> None:
        super().__init__(f"HTTP {status} for {url}")
        self.status = status


class CorruptGzipError(Exception):
    """The downloaded file is not a complete gzip stream."""


@dataclass(frozen=True)
class DownloadResult:
    hour: str
    status: str  # "ok" | "missing_upstream"
    http_status: int
    attempts: int
    path: Path | None = None
    size: int | None = None
    sha256: str | None = None
    etag: str | None = None
    last_modified: str | None = None


def _is_retryable(exc: BaseException) -> bool:
    return isinstance(exc, RetryableHTTPError | CorruptGzipError | httpx.TransportError)


def verify_gzip(path: Path) -> None:
    """Decompress the whole file in a stream; raise CorruptGzipError if it is truncated/corrupt."""
    try:
        with gzip.open(path, "rb") as fh:
            while fh.read(1 << 20):
                pass
    except (EOFError, OSError, zlib.error) as exc:
        raise CorruptGzipError(f"{path.name}: {exc}") from exc


async def _download_once(
    client: httpx.AsyncClient, hour: str, dest: Path
) -> tuple[int, int | None, str | None, str | None, str | None]:
    url = url_for(hour)
    async with client.stream("GET", url) as resp:
        if resp.status_code == 404:
            return 404, None, None, None, None
        if resp.status_code in RETRYABLE_STATUS:
            raise RetryableHTTPError(resp.status_code, url)
        resp.raise_for_status()
        sha = hashlib.sha256()
        size = 0
        with dest.open("wb") as fh:
            async for chunk in resp.aiter_bytes(1 << 20):
                sha.update(chunk)
                size += len(chunk)
                fh.write(chunk)
        etag = resp.headers.get("ETag")
        last_modified = resp.headers.get("Last-Modified")
    verify_gzip(dest)
    return resp.status_code, size, sha.hexdigest(), etag, last_modified


async def download_hour(
    client: httpx.AsyncClient,
    hour: str,
    dest: Path,
    *,
    max_attempts: int = 5,
    wait_initial: float = 2.0,
    wait_max: float = 60.0,
) -> DownloadResult:
    """Download one hour to `dest`. Raises the last error after `max_attempts`."""
    attempts = 0

    def _log_retry(state: RetryCallState) -> None:
        exc = state.outcome.exception() if state.outcome else None
        log.warning("download.retry", hour=hour, attempt=state.attempt_number, error=str(exc))

    retrying = AsyncRetrying(
        retry=retry_if_exception(_is_retryable),
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential_jitter(multiplier=wait_initial, max=wait_max),
        before_sleep=_log_retry,
        reraise=True,
    )
    async for attempt in retrying:
        with attempt:
            attempts = attempt.retry_state.attempt_number
            status, size, sha, etag, last_modified = await _download_once(client, hour, dest)

    if status == 404:
        dest.unlink(missing_ok=True)
        return DownloadResult(hour, "missing_upstream", 404, attempts)
    return DownloadResult(hour, "ok", status, attempts, dest, size, sha, etag, last_modified)


def make_client(user_agent: str, *, timeout_s: float = 60.0) -> httpx.AsyncClient:
    """HTTP/1.1 client (HTTP/2 not verified against GH Archive) with a descriptive User-Agent."""
    return httpx.AsyncClient(
        headers={"User-Agent": user_agent},
        timeout=httpx.Timeout(timeout_s, connect=15.0),
        follow_redirects=True,
    )

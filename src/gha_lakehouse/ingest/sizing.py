"""Sizing measurements for docs/sizing.md: HEAD a random sample of hours, fully measure a few files.

Nothing here estimates from memory: every figure comes from a real HTTP response or a real file.
"""

from __future__ import annotations

import asyncio
import gzip
import random
import statistics
import tempfile
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

import orjson

from gha_lakehouse.ingest.downloader import download_hour, make_client
from gha_lakehouse.ingest.hours import url_for


@dataclass
class HeadSample:
    sizes: dict[str, int] = field(default_factory=dict)  # hour -> Content-Length
    missing: list[str] = field(default_factory=list)

    def stats_mb(self) -> dict[str, float]:
        mb = sorted(v / 1e6 for v in self.sizes.values())
        if not mb:
            return {}
        p95 = mb[min(len(mb) - 1, round(0.95 * (len(mb) - 1)))]
        return {
            "n": float(len(mb)),
            "mean": statistics.fmean(mb),
            "median": statistics.median(mb),
            "p95": p95,
            "min": mb[0],
            "max": mb[-1],
        }


async def head_sizes(
    hours: list[str], sample: int, seed: int, user_agent: str, concurrency: int = 4
) -> HeadSample:
    rng = random.Random(seed)
    picked = sorted(rng.sample(hours, min(sample, len(hours))))
    result = HeadSample()
    sem = asyncio.Semaphore(concurrency)
    async with make_client(user_agent) as client:

        async def one(hour: str) -> None:
            async with sem:
                resp = await client.head(url_for(hour))
            if resp.status_code == 404:
                result.missing.append(hour)
            elif resp.status_code == 200 and resp.headers.get("Content-Length"):
                result.sizes[hour] = int(resp.headers["Content-Length"])
            else:
                resp.raise_for_status()

        await asyncio.gather(*(one(h) for h in picked))
    return result


@dataclass(frozen=True)
class FileMeasure:
    hour: str
    compressed_bytes: int
    uncompressed_bytes: int
    lines: int
    types: dict[str, int]


async def measure_files(hours: list[str], user_agent: str) -> list[FileMeasure]:
    """Download each hour once and count lines, uncompressed bytes and events per type."""
    out: list[FileMeasure] = []
    async with make_client(user_agent) as client:
        with tempfile.TemporaryDirectory(prefix="gha-sizing-") as tmp:
            for hour in hours:
                path = Path(tmp) / f"{hour}.json.gz"
                dl = await download_hour(client, hour, path)
                if dl.status != "ok" or dl.size is None:
                    continue
                lines = unc = 0
                types: Counter[str] = Counter()
                with gzip.open(path, "rb") as fh:
                    for raw in fh:
                        lines += 1
                        unc += len(raw)
                        try:
                            types[str(orjson.loads(raw).get("type"))] += 1
                        except orjson.JSONDecodeError:
                            types["<malformed>"] += 1
                out.append(FileMeasure(hour, dl.size, unc, lines, dict(types.most_common())))
                path.unlink()
    return out


def run_head_sizes(hours: list[str], sample: int, seed: int, user_agent: str) -> HeadSample:
    return asyncio.run(head_sizes(hours, sample, seed, user_agent))


def run_measure_files(hours: list[str], user_agent: str) -> list[FileMeasure]:
    return asyncio.run(measure_files(hours, user_agent))

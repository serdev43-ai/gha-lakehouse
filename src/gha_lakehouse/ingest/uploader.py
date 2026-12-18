"""Landing sinks: where filtered hour files and manifest markers are written.

- `LocalSink`: a directory (local runs, tests, `make local-demo`).
- `VolumeSink`: a Unity Catalog Volume via databricks-sdk Files API (prod).

Both expose the same small interface so the ingestion logic does not know where it writes.
Uploads overwrite the same path, which makes re-ingesting an hour idempotent; every upload is
verified by comparing the remote size with the local size.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient


class UploadVerificationError(RuntimeError):
    """Remote size differs from the local file after upload."""


class Sink(Protocol):
    root: str

    def put_file(self, local: Path, rel_path: str) -> int:
        """Upload (overwrite) and return the verified remote size in bytes."""
        ...

    def read_text(self, rel_path: str) -> str | None:
        """Text of a small file, or None if it does not exist."""
        ...

    def write_text(self, rel_path: str, text: str) -> None: ...

    def list_dir(self, rel_dir: str) -> list[str]:
        """File names directly under rel_dir (empty if it does not exist)."""
        ...


class LocalSink:
    def __init__(self, root: Path) -> None:
        self.root = str(root)
        self._root = root

    def put_file(self, local: Path, rel_path: str) -> int:
        target = self._root / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".tmp")
        shutil.copyfile(local, tmp)
        tmp.replace(target)  # atomic on the same filesystem
        size = target.stat().st_size
        if size != local.stat().st_size:
            raise UploadVerificationError(f"{rel_path}: {size} != {local.stat().st_size}")
        return size

    def read_text(self, rel_path: str) -> str | None:
        path = self._root / rel_path
        return path.read_text() if path.exists() else None

    def write_text(self, rel_path: str, text: str) -> None:
        path = self._root / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(text)
        tmp.replace(path)

    def list_dir(self, rel_dir: str) -> list[str]:
        path = self._root / rel_dir
        return sorted(p.name for p in path.iterdir() if p.is_file()) if path.is_dir() else []


class VolumeSink:
    """Unity Catalog Volume, e.g. root=/Volumes/gha_dev/landing/gharchive."""

    def __init__(self, root: str, client: WorkspaceClient | None = None) -> None:
        if not root.startswith("/Volumes/"):
            raise ValueError(f"volume root must start with /Volumes/: {root}")
        self.root = root.rstrip("/")
        self._client = client

    @property
    def client(self) -> WorkspaceClient:
        if self._client is None:
            from databricks.sdk import WorkspaceClient

            self._client = WorkspaceClient()
        return self._client

    def _abs(self, rel_path: str) -> str:
        return f"{self.root}/{rel_path}"

    def put_file(self, local: Path, rel_path: str) -> int:
        with local.open("rb") as fh:
            self.client.files.upload(self._abs(rel_path), fh, overwrite=True)
        meta = self.client.files.get_metadata(self._abs(rel_path))
        expected = local.stat().st_size
        if meta.content_length != expected:
            raise UploadVerificationError(f"{rel_path}: {meta.content_length} != {expected}")
        return expected

    def read_text(self, rel_path: str) -> str | None:
        from databricks.sdk.errors import NotFound

        try:
            resp = self.client.files.download(self._abs(rel_path))
        except NotFound:
            return None
        if resp.contents is None:
            return None
        with resp.contents as body:
            data: bytes = body.read()
        return data.decode()

    def write_text(self, rel_path: str, text: str) -> None:
        import io

        self.client.files.upload(self._abs(rel_path), io.BytesIO(text.encode()), overwrite=True)

    def list_dir(self, rel_dir: str) -> list[str]:
        from databricks.sdk.errors import NotFound

        try:
            entries = self.client.files.list_directory_contents(self._abs(rel_dir))
            return sorted(e.name for e in entries if e.name and not e.is_directory)
        except NotFound:
            return []

"""Upload finished pimon event files to a Databricks Unity Catalog Volume.

Only finished ``events-*.jsonl`` files are sent; ``current.jsonl.part`` is still being
written and is never touched. Each uploaded file is moved into ``<dir>/uploaded/`` so a
restart never sends it twice, and a file that already exists in the Volume (HTTP 409) counts
as uploaded, so a crash between upload and move is also safe. Network errors, HTTP 429 and
5xx responses are retried with exponential backoff.

Configuration comes from the environment only, never from files in the repo:

    DATABRICKS_HOST   e.g. https://dbc-1234abcd-5678.cloud.databricks.com
    DATABRICKS_TOKEN  a personal access token
    LAKEHOUSE_VOLUME  e.g. /Volumes/workspace/payments/landing/events

Examples::

    python upload.py --dir events --dry-run
    python upload.py --dir events --watch 30
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

RETRYABLE = {429, 500, 502, 503, 504}


class UploadError(Exception):
    pass


@dataclass
class Target:
    host: str
    token: str
    volume: str

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "Target":
        env = os.environ if env is None else env
        missing = [k for k in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "LAKEHOUSE_VOLUME") if not env.get(k)]
        if missing:
            raise UploadError("missing environment variables: " + ", ".join(missing))
        volume = env["LAKEHOUSE_VOLUME"].rstrip("/")
        if not volume.startswith("/Volumes/"):
            raise UploadError("LAKEHOUSE_VOLUME must start with /Volumes/")
        host = env["DATABRICKS_HOST"].rstrip("/")
        if not host.startswith(("https://", "http://127.0.0.1", "http://localhost")):
            raise UploadError("DATABRICKS_HOST must be an https:// URL")
        return cls(host=host, token=env["DATABRICKS_TOKEN"], volume=volume)

    def url_for(self, name: str) -> str:
        path = urllib.parse.quote(f"{self.volume}/{name}")
        return f"{self.host}/api/2.0/fs/files{path}?overwrite=false"


def finished_files(directory: Path) -> list[Path]:
    return sorted(p for p in directory.glob("events-*.jsonl") if p.is_file())


def put_file(target: Target, path: Path, *, attempts: int = 5, base_delay: float = 1.0,
             timeout: float = 30.0, sleep: Callable[[float], None] = time.sleep) -> str:
    """Upload one file. Returns "uploaded" or "already there"; raises UploadError otherwise."""
    data = path.read_bytes()
    last = ""
    for attempt in range(attempts):
        req = urllib.request.Request(target.url_for(path.name), data=data, method="PUT", headers={
            "Authorization": f"Bearer {target.token}",
            "Content-Type": "application/octet-stream",
        })
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if 200 <= resp.status < 300:
                    return "uploaded"
                last = f"HTTP {resp.status}"
        except urllib.error.HTTPError as e:
            if e.code == 409:
                return "already there"
            if e.code not in RETRYABLE:
                raise UploadError(f"{path.name}: HTTP {e.code} {e.read()[:300]!r}") from None
            last = f"HTTP {e.code}"
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last = str(getattr(e, "reason", e))
        if attempt < attempts - 1:
            sleep(base_delay * 2 ** attempt)
    raise UploadError(f"{path.name}: gave up after {attempts} attempts ({last})")


def upload_once(directory: Path, target: Target | None, *, dry_run: bool = False, **kw) -> dict[str, int]:
    """Upload every finished file in directory. Returns counts by outcome."""
    counts = {"uploaded": 0, "already there": 0, "failed": 0, "would upload": 0}
    done_dir = directory / "uploaded"
    for path in finished_files(directory):
        if dry_run:
            counts["would upload"] += 1
            print(f"[dry-run] {path.name} ({path.stat().st_size} bytes)")
            continue
        try:
            outcome = put_file(target, path, **kw)
        except UploadError as e:
            counts["failed"] += 1
            print(f"[failed] {e}", file=sys.stderr)
            continue
        done_dir.mkdir(exist_ok=True)
        path.replace(done_dir / path.name)
        counts[outcome] += 1
        print(f"[{outcome}] {path.name}")
    return counts


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--dir", type=Path, default=Path("events"), help="folder pimon writes event files to")
    p.add_argument("--dry-run", action="store_true", help="list what would be uploaded, send nothing")
    p.add_argument("--watch", type=float, default=0, metavar="SECONDS",
                   help="keep running and check for new files every SECONDS")
    a = p.parse_args(argv)
    if not a.dir.is_dir():
        p.error(f"{a.dir} is not a folder")
    target = None
    if not a.dry_run:
        try:
            target = Target.from_env()
        except UploadError as e:
            p.error(str(e))
    while True:
        counts = upload_once(a.dir, target, dry_run=a.dry_run)
        summary = ", ".join(f"{k} {v}" for k, v in counts.items() if v)
        if summary:
            print(summary)
        if not a.watch:
            return 1 if counts["failed"] else 0
        time.sleep(a.watch)


if __name__ == "__main__":
    sys.exit(main())

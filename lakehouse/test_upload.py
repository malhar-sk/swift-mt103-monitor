"""Tests for upload.py against a local fake of the Databricks Files API."""

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import unquote, urlparse

import pytest

import upload
from upload import Target, UploadError, put_file, upload_once


class FakeFilesAPI:
    """Stores PUT bodies by path; `script` lists status codes to return before succeeding."""

    def __init__(self):
        self.files, self.script, self.requests = {}, [], []
        api = self

        class Handler(BaseHTTPRequestHandler):
            def do_PUT(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                url = urlparse(self.path)
                path = unquote(url.path.removeprefix("/api/2.0/fs/files"))
                api.requests.append((path, self.headers.get("Authorization"), url.query))
                code = api.script.pop(0) if api.script else (409 if path in api.files else 204)
                if code == 204:
                    api.files[path] = body
                self.send_response(code)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.host = f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()


@pytest.fixture
def api():
    a = FakeFilesAPI()
    yield a
    a.close()


@pytest.fixture
def target(api):
    return Target(host=api.host, token="test-token", volume="/Volumes/workspace/payments/landing/events")


def make_files(d, n=3):
    for i in range(n):
        (d / f"events-2026121{i}T090000.000000000Z.jsonl").write_text('{"event":"sent"}\n')
    (d / "current.jsonl.part").write_text('{"event":"sent"}\n')


def no_sleep(_):
    pass


def test_uploads_finished_files_only_and_moves_them(tmp_path, api, target):
    make_files(tmp_path)
    counts = upload_once(tmp_path, target, sleep=no_sleep)
    assert counts["uploaded"] == 3 and counts["failed"] == 0
    assert sorted(api.files) == sorted(
        f"/Volumes/workspace/payments/landing/events/events-2026121{i}T090000.000000000Z.jsonl" for i in range(3))
    assert all(auth == "Bearer test-token" for _, auth, _ in api.requests)
    assert all(q == "overwrite=false" for _, _, q in api.requests)
    assert (tmp_path / "current.jsonl.part").exists()
    assert len(list((tmp_path / "uploaded").iterdir())) == 3
    assert upload_once(tmp_path, target, sleep=no_sleep)["uploaded"] == 0  # nothing sent twice


def test_existing_file_counts_as_uploaded(tmp_path, api, target):
    make_files(tmp_path, 1)
    f = next(tmp_path.glob("events-*.jsonl"))
    api.files[f"{target.volume}/{f.name}"] = b"earlier upload"
    counts = upload_once(tmp_path, target, sleep=no_sleep)
    assert counts["already there"] == 1
    assert (tmp_path / "uploaded" / f.name).exists()


def test_retries_then_succeeds(tmp_path, api, target):
    make_files(tmp_path, 1)
    api.script = [503, 429]
    delays = []
    assert put_file(target, next(tmp_path.glob("events-*.jsonl")), sleep=delays.append) == "uploaded"
    assert delays == [1.0, 2.0]


def test_gives_up_and_keeps_the_file(tmp_path, api, target):
    make_files(tmp_path, 1)
    api.script = [500] * 5
    counts = upload_once(tmp_path, target, sleep=no_sleep)
    assert counts["failed"] == 1
    assert len(list(tmp_path.glob("events-*.jsonl"))) == 1  # still there for the next run


def test_client_errors_are_not_retried(tmp_path, api, target):
    make_files(tmp_path, 1)
    api.script = [403]
    with pytest.raises(UploadError, match="403"):
        put_file(target, next(tmp_path.glob("events-*.jsonl")), sleep=no_sleep)
    assert len(api.requests) == 1


def test_unreachable_host_is_retried_then_fails(tmp_path):
    make_files(tmp_path, 1)
    dead = Target(host="http://127.0.0.1:9", token="t", volume="/Volumes/a/b/c")
    with pytest.raises(UploadError, match="gave up after 2 attempts"):
        put_file(dead, next(tmp_path.glob("events-*.jsonl")), attempts=2, timeout=2, sleep=no_sleep)


def test_dry_run_sends_nothing(tmp_path, capsys):
    make_files(tmp_path, 2)
    counts = upload_once(tmp_path, None, dry_run=True)
    assert counts["would upload"] == 2
    assert not (tmp_path / "uploaded").exists()


@pytest.mark.parametrize("env, message", [
    ({}, "missing environment variables"),
    ({"DATABRICKS_HOST": "https://x", "DATABRICKS_TOKEN": "t", "LAKEHOUSE_VOLUME": "/tmp/x"}, "/Volumes/"),
    ({"DATABRICKS_HOST": "http://x", "DATABRICKS_TOKEN": "t", "LAKEHOUSE_VOLUME": "/Volumes/a/b/c"}, "https"),
])
def test_config_is_checked(env, message):
    with pytest.raises(UploadError, match=message):
        Target.from_env(env)


def test_url_is_encoded():
    t = Target(host="https://h", token="t", volume="/Volumes/a/b/my files")
    assert t.url_for("events-1.jsonl") == "https://h/api/2.0/fs/files/Volumes/a/b/my%20files/events-1.jsonl?overwrite=false"


def test_cli_dry_run(tmp_path, capsys):
    make_files(tmp_path, 1)
    assert upload.main(["--dir", str(tmp_path), "--dry-run"]) == 0
    assert "would upload 1" in capsys.readouterr().out

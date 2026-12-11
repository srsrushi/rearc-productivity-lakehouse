import json

from types import SimpleNamespace

import pytest

from src.ingestion.bls_ingestion import (
    BLS_URL,
    discover_files,
)
from src.ingestion.main import (
    IngestionPipeline,
    MANIFEST,
    PENDING,
    validate_file,
)
from src.ingestion.manifest import checksum
from src.ingestion.population_ingestion import (
    POPULATION_URL,
    validate_population,
)


POPULATION = json.dumps({
    "page": {"total": 1},
    "data": [{
        "Nation ID": "01000US",
        "Nation": "United States",
        "Year": 2018,
        "Population": 327167439.0,
    }],
}).encode()


def test_dynamic_file_discovery():
    html = """
    <a href="../">Parent</a>
    <a href="pr.series">Series</a>
    <a href="pr.newfile">New file</a>
    <a href="https://example.com/other">External</a>
    <a href="nested/">Directory</a>
    """

    assert set(discover_files(html)) == {
        "pr.series", "pr.newfile"
    }


def test_empty_directory_fails_safely():
    with pytest.raises(RuntimeError):
        discover_files("<html>No files</html>")


def test_checksum_change_detection():
    assert checksum(b"abc") == checksum(b"abc")
    assert checksum(b"abc") != checksum(b"abcd")


def test_population_contract():
    validate_population(POPULATION)

    with pytest.raises(ValueError):
        validate_population(b'{"data":[]}')


def test_schema_drift():
    with pytest.raises(ValueError):
        validate_file(
            "bls",
            "pr.series",
            b"unexpected_header\ninvalid_data",
        )


class MemoryStore:
    def __init__(self):
        self.data = {}

    def exists(self, path):
        return path in self.data

    def read_json(self, path, default=None):
        if path not in self.data:
            return default

        return json.loads(self.data[path])

    def write_json(self, path, value, overwrite=True):
        self.write(
            path,
            json.dumps(value).encode(),
            overwrite=overwrite,
        )

    def write(self, path, content, overwrite=False):
        if not overwrite and path in self.data:
            raise RuntimeError("File already exists")

        self.data[path] = content

    def archive(self, path, content):
        self.data.setdefault(path, content)

    def delete(self, path):
        self.data.pop(path, None)

    def list_files(self, path):
        prefix = path.rstrip("/") + "/"

        return {
            key[len(prefix):]
            for key in self.data
            if key.startswith(prefix)
            and "/" not in key[len(prefix):]
        }


class FakeHttp:
    def __init__(self):
        self.files = {
            "pr.a": b"first",
            "pr.b": b"second",
        }

    def get(self, url, previous=None):
        if url == BLS_URL:
            body = "".join(
                f'<a href="{name}">{name}</a>'
                for name in self.files
            ).encode()

        elif url == POPULATION_URL:
            body = POPULATION

        else:
            body = self.files[url.removeprefix(BLS_URL)]

        return SimpleNamespace(
            status_code=200,
            content=body,
            text=body.decode(),
            headers={},
        )


def test_ingestion_lifecycle():
    pipeline = IngestionPipeline.__new__(
        IngestionPipeline
    )

    pipeline.store = MemoryStore()
    pipeline.http = FakeHttp()

    first = pipeline.run()
    assert first["counts"] == {"NEW": 3}

    second = pipeline.run()
    assert second["counts"] == {"UNCHANGED": 3}

    pipeline.http.files = {
        "pr.b": b"updated",
        "pr.c": b"new",
    }

    third = pipeline.run()

    assert third["counts"] == {
        "MODIFIED": 1,
        "NEW": 1,
        "UNCHANGED": 1,
        "REMOVED": 1,
    }

    assert not pipeline.store.exists("current/bls/pr.a")
    assert pipeline.store.data["current/bls/pr.b"] == b"updated"

    old_version = (
        f"versions/bls/pr.a/{checksum(b'first')}/pr.a"
    )

    assert pipeline.store.exists(old_version)

    manifest = pipeline.store.read_json(MANIFEST)

    assert "bls/pr.a" not in manifest["files"]
    assert "bls/pr.c" in manifest["files"]


def test_interrupted_publication_recovery():
    pipeline = IngestionPipeline.__new__(
        IngestionPipeline
    )

    pipeline.store = MemoryStore()
    pipeline.http = FakeHttp()

    pipeline.run()

    pipeline.store.write_json(
        PENDING, {"run_id": "interrupted"}
    )

    pipeline.store.write(
        "current/bls/pr.a",
        b"incorrect",
        overwrite=True,
    )

    pipeline.run()

    assert pipeline.store.data[
        "current/bls/pr.a"
    ] == b"first"

    assert not pipeline.store.exists(PENDING)

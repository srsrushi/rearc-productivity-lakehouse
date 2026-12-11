import argparse
import csv
import json
import os
import uuid

from collections import Counter
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient

from .http_client import HttpClient
from .bls_ingestion import BLSIngestion
from .population_ingestion import (
    PopulationIngestion,
    validate_population,
)
from .manifest import VolumeStore, checksum


DEFAULT_VOLUME = (
    "/Volumes/rearc_productivity/bronze/raw_files"
)

MANIFEST = "_metadata/manifest.json"
PENDING = "_metadata/pending.json"

EXPECTED_HEADERS = {
    "pr.data.1.AllData": [
        "series_id", "year", "period",
        "value", "footnote_codes",
    ],
    "pr.data.0.Current": [
        "series_id", "year", "period",
        "value", "footnote_codes",
    ],
    "pr.series": [
        "series_id", "sector_code", "class_code",
        "measure_code", "duration_code", "seasonal",
        "base_year", "footnote_codes", "series_title",
        "begin_year", "begin_period", "end_year",
        "end_period",
    ],
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def validate_file(source, name, content):
    if not content:
        raise ValueError(f"Empty source file: {name}")

    preview = content[:500].lstrip().lower()

    if preview.startswith((b"<html", b"<!doctype html")):
        raise ValueError(f"Unexpected HTML response: {name}")

    if source == "datausa":
        validate_population(content)

    elif name in EXPECTED_HEADERS:
        first_line = content.splitlines()[0]
        header = next(csv.reader(
            [first_line.decode("utf-8-sig")],
            delimiter="\t",
        ))

        header = [column.strip() for column in header]

        if header != EXPECTED_HEADERS[name]:
            raise ValueError(
                f"Unexpected schema for {name}: {header}"
            )

        print(f"SCHEMA PASS: {name}", flush=True)


class IngestionPipeline:
    def __init__(self, client, volume):
        self.store = VolumeStore(client, volume)
        self.http = HttpClient()

    def run(self):
        run_id = uuid.uuid4().hex

        previous = self.store.read_json(
            MANIFEST, {"files": {}}
        )["files"]

        recovering = self.store.exists(PENDING)

        if recovering:
            print("Recovering interrupted ingestion")

        sources = {
            "bls": BLSIngestion(self.http).discover(),
            "datausa": PopulationIngestion().discover(),
        }

        print(f"Discovered BLS files: {len(sources['bls'])}")

        current = {}
        changes = {}
        statuses = Counter()

        # Discover and validate all sources before publishing
        # changes to the active landing directory.
        for source, files in sources.items():
            for name, url in sorted(files.items()):
                key = f"{source}/{name}"
                old = previous.get(key)
                active_path = f"current/{key}"

                can_skip = (
                    old is not None
                    and not recovering
                    and self.store.exists(active_path)
                )

                response = self.http.get(
                    url, old if can_skip else None
                )

                if response.status_code == 304:
                    if not can_skip:
                        raise RuntimeError(
                            f"Unexpected HTTP 304: {key}"
                        )

                    current[key] = old
                    statuses["UNCHANGED"] += 1
                    print(f"UNCHANGED: {key} (HTTP 304)")
                    continue

                content = response.content
                digest = checksum(content)

                same_content = (
                    old is not None
                    and old["sha256"] == digest
                )

                if same_content and can_skip:
                    status = "UNCHANGED"
                    metadata = dict(old)

                else:
                    validate_file(source, name, content)

                    status = (
                        "RECOVERED" if same_content
                        else "MODIFIED" if old
                        else "NEW"
                    )

                    archive_path = (
                        f"versions/{key}/{digest}/{name}"
                    )

                    metadata = {
                        "source": source,
                        "name": name,
                        "source_url": url,
                        "sha256": digest,
                        "size_bytes": len(content),
                        "archive_path": archive_path,
                        "active_path": active_path,
                        "ingested_at": utc_now(),
                    }

                    self.store.archive(
                        archive_path, content
                    )

                    changes[key] = content

                metadata["etag"] = response.headers.get("ETag")
                metadata["last_modified"] = (
                    response.headers.get("Last-Modified")
                )

                current[key] = metadata

                statuses[status] += 1
                print(f"{status}: {key}", flush=True)

        removed = sorted(set(previous) - set(current))

        for key in removed:
            statuses["REMOVED"] += 1
            print(f"REMOVED: {key}")

        # Mark publication in progress. If it fails, the next
        # execution restores the complete current source state.
        self.store.write_json(
            PENDING,
            {"run_id": run_id, "started_at": utc_now()},
        )

        for key, content in changes.items():
            self.store.write(
                f"current/{key}",
                content,
                overwrite=True,
            )

        # Remove files no longer listed by the provider.
        # Historical versions remain untouched.
        for source, files in sources.items():
            existing = self.store.list_files(
                f"current/{source}"
            )

            for name in sorted(existing - set(files)):
                self.store.delete(
                    f"current/{source}/{name}"
                )

        manifest = {
            "run_id": run_id,
            "published_at": utc_now(),
            "files": current,
        }

        audit = {
            "run_id": run_id,
            "completed_at": utc_now(),
            "status": "COMPLETED",
            "counts": dict(statuses),
            "removed_files": removed,
            "active_file_count": len(current),
            "files": current,
        }

        self.store.write_json(
            f"_metadata/runs/{run_id}.json",
            audit,
            overwrite=False,
        )

        self.store.write_json(MANIFEST, manifest)
        self.store.delete(PENDING)

        print("\nINGESTION COMPLETED")
        print(json.dumps(audit["counts"], indent=2))
        print(f"Active files: {len(current)}")

        return audit


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        default=os.environ.get(
            "DATABRICKS_CONFIG_PROFILE", "REARC_DEV"
        ),
    )

    parser.add_argument(
        "--volume",
        default=DEFAULT_VOLUME,
    )

    args = parser.parse_args()

    client = WorkspaceClient(profile=args.profile)

    IngestionPipeline(client, args.volume).run()


if __name__ == "__main__":
    main()

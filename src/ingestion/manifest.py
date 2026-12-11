import hashlib
import io
import json
import posixpath

from databricks.sdk.errors import NotFound


def checksum(content):
    return hashlib.sha256(content).hexdigest()


class VolumeStore:
    def __init__(self, client, root):
        self.files = client.files
        self.root = root.rstrip("/")

    def path(self, relative):
        return f"{self.root}/{relative}"

    def exists(self, relative):
        try:
            self.files.get_metadata(self.path(relative))
            return True
        except NotFound:
            return False

    def read(self, relative):
        response = self.files.download(self.path(relative))

        with response.contents as stream:
            return stream.read()

    def write(self, relative, content, overwrite=False):
        path = self.path(relative)

        self.files.create_directory(
            posixpath.dirname(path)
        )

        self.files.upload(
            file_path=path,
            contents=io.BytesIO(content),
            overwrite=overwrite,
        )

    def read_json(self, relative, default=None):
        try:
            return json.loads(self.read(relative))
        except NotFound:
            return default

    def write_json(self, relative, value, overwrite=True):
        self.write(
            relative,
            json.dumps(
                value, indent=2, sort_keys=True
            ).encode("utf-8"),
            overwrite=overwrite,
        )

    def delete(self, relative):
        try:
            self.files.delete(self.path(relative))
        except NotFound:
            pass

    def archive(self, relative, content):
        if not self.exists(relative):
            self.write(relative, content)

    def list_files(self, relative):
        path = self.path(relative)
        self.files.create_directory(path)

        return {
            posixpath.basename(entry.path.rstrip("/"))
            for entry in self.files.list_directory_contents(path)
            if not entry.is_directory
        }

from urllib.parse import urljoin, urlparse, unquote

from bs4 import BeautifulSoup


BLS_URL = "https://download.bls.gov/pub/time.series/pr/"


def discover_files(html):
    soup = BeautifulSoup(html, "html.parser")
    base = urlparse(BLS_URL)
    files = {}

    for anchor in soup.find_all("a", href=True):
        url = urljoin(BLS_URL, anchor["href"])
        parsed = urlparse(url)

        if parsed.scheme != "https":
            continue

        if parsed.netloc != base.netloc:
            continue

        if not parsed.path.startswith(base.path):
            continue

        name = unquote(parsed.path[len(base.path):])

        if (
            not name
            or "/" in name
            or "\\" in name
            or name in {".", ".."}
            or parsed.query
            or parsed.fragment
        ):
            continue

        files[name] = url

    if not files:
        raise RuntimeError(
            "No BLS files discovered. Refusing deletion reconciliation."
        )

    return files


class BLSIngestion:
    def __init__(self, http):
        self.http = http

    def discover(self):
        response = self.http.get(BLS_URL)
        return discover_files(response.text)

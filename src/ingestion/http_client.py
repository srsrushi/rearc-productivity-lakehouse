import os
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class HttpClient:
    def __init__(self):
        email = os.environ.get("BLS_CONTACT_EMAIL", "").strip()

        if not email or "@" not in email:
            raise ValueError("Configure BLS_CONTACT_EMAIL")

        self.session = requests.Session()

        retry = Retry(
            total=3,
            connect=3,
            read=3,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            respect_retry_after_header=True,
        )

        self.session.mount(
            "https://",
            HTTPAdapter(max_retries=retry),
        )

        self.user_agent = (
            f"ProductivityLakehouse/1.0 (contact: {email})"
        )

    def get(self, url, previous=None):
        time.sleep(1)

        headers = {"User-Agent": self.user_agent}

        if previous:
            if previous.get("etag"):
                headers["If-None-Match"] = previous["etag"]

            if previous.get("last_modified"):
                headers["If-Modified-Since"] = (
                    previous["last_modified"]
                )

        response = self.session.get(
            url,
            headers=headers,
            timeout=(10, 60),
        )

        if response.status_code == 403:
            raise PermissionError(
                f"BLS/API access forbidden: {url}. "
                "Check source access policy and contact details."
            )

        if response.status_code == 304:
            return response

        response.raise_for_status()

        if response.status_code != 200:
            raise RuntimeError(
                f"Unexpected HTTP status: {response.status_code}"
            )

        return response

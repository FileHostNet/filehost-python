"""Official Python client for the FileHost.net API.

One file, no dependencies, Python 3.8+. Save it next to your script:

    curl -O https://filehost.net/sdk/filehost.py

    from filehost import FileHost
    fh = FileHost("YOUR_API_KEY")          # or set FILEHOST_API_KEY
    video = fh.upload("movie.mp4", title="My movie")
    print(video["file_code"], fh.file_info(video["file_code"]))

Reference: https://filehost.net/api-docs (Markdown: /api-docs.md, OpenAPI: /openapi.json)
License: MIT
"""

import concurrent.futures
import hashlib
import hmac
import json
import mimetypes
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

__version__ = "1.0.3"
__all__ = ["FileHost", "FileHostError", "verify_webhook"]

DEFAULT_BASE_URL = "https://api.filehost.net"
# Files above this size go through the resumable (chunked) upload.
CHUNKED_THRESHOLD = 64 * 1024 * 1024
# Parts of a resumable upload sent at once: at least, and at most on a fast line.
CHUNK_PARALLEL = 3
CHUNK_PARALLEL_MAX = 8


class FileHostError(Exception):
    """An API error. `status` is the HTTP status (0 for network errors), `body` the decoded answer."""

    def __init__(self, message, status=0, body=None, retry_after=None):
        super().__init__(message)
        self.message = message
        self.status = status
        self.body = body
        self.retry_after = retry_after

    def __str__(self):
        return "%s (HTTP %s)" % (self.message, self.status) if self.status else self.message


def _codes(value):
    if isinstance(value, (list, tuple, set)):
        return ",".join(str(v) for v in value)
    return str(value)


def _clean(params):
    out = {}
    for k, v in (params or {}).items():
        if v is None:
            continue
        if isinstance(v, bool):
            v = 1 if v else 0
        out[k] = v
    return out


class FileHost:
    """Client for https://api.filehost.net. Every method returns the `result` of the answer."""

    def __init__(self, api_key=None, base_url=None, timeout=60, max_retries=3, user_agent=None):
        self.api_key = api_key or os.environ.get("FILEHOST_API_KEY", "")
        if not self.api_key:
            raise ValueError("An API key is required (Settings > API on filehost.net, or FILEHOST_API_KEY).")
        self.base_url = (base_url or os.environ.get("FILEHOST_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self.user_agent = user_agent or "filehost-python/" + __version__
        # Rate limit headers of the last answer (X-RateLimit-Remaining-Hour and so on).
        self.rate_limit = {}

    # -- transport ---------------------------------------------------------------------------

    def _url(self, path, params=None):
        if not path.startswith("http") and path.startswith("/api/") and self.base_url.lower().split("://", 1)[-1].startswith("api."):
            path = path[4:]  # on the API host (api.filehost.net) the paths have no /api prefix
        url = path if path.startswith("http") else self.base_url + path
        params = _clean(params)
        if params:
            url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
        return url

    def _send(self, url, method="GET", data=None, headers=None, envelope=True):
        """One HTTP request with retries on 429/503 and network errors. Returns the decoded JSON."""
        attempt = 0
        while True:
            req = urllib.request.Request(url, data=data, method=method)
            req.add_header("X-API-Key", self.api_key)
            req.add_header("Accept", "application/json")
            req.add_header("User-Agent", self.user_agent)
            for k, v in (headers or {}).items():
                req.add_header(k, v)
            status, body, retry_after = 0, None, None
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as res:
                    status = res.status
                    self._remember_limits(res.headers)
                    raw = res.read()
            except urllib.error.HTTPError as e:
                status = e.code
                self._remember_limits(e.headers)
                retry_after = e.headers.get("Retry-After") if e.headers else None
                raw = e.read()
            except (urllib.error.URLError, OSError) as e:
                if attempt < self.max_retries:
                    attempt += 1
                    time.sleep(min(2 ** attempt, 30))
                    continue
                raise FileHostError("Network error: %s" % getattr(e, "reason", e))

            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
            except ValueError:
                body = {"msg": raw[:200].decode("utf-8", "replace")}

            if status in (429, 503) and attempt < self.max_retries:
                attempt += 1
                wait = int(retry_after) if retry_after and str(retry_after).isdigit() else 2 ** attempt
                time.sleep(min(max(wait, 1), 60))
                continue

            if status >= 400 or (envelope and isinstance(body, dict) and isinstance(body.get("status"), int) and body["status"] >= 400):
                msg = (body.get("msg") or body.get("message") or "Request failed") if isinstance(body, dict) else "Request failed"
                raise FileHostError(msg, status or body.get("status", 0), body, retry_after)
            if not envelope and isinstance(body, dict) and body.get("status") == "fail":
                raise FileHostError(body.get("message") or "Request failed", status, body)
            return body

    def _remember_limits(self, headers):
        if headers:
            self.rate_limit = {k: v for k, v in headers.items() if k.lower().startswith(("x-ratelimit", "x-upload"))}

    def request(self, path, params=None):
        """GET any API path ("/api/file/info") and return the `result` of the answer."""
        body = self._send(self._url(path, params))
        return body.get("result") if isinstance(body, dict) else body

    # -- account -----------------------------------------------------------------------------

    def account_info(self):
        return self.request("/api/account/info")

    def account_stats(self, last=None, from_date=None, to_date=None):
        """Daily views and earnings: the last N days (default 7, max 120) or a date range (YYYY-MM-DD)."""
        return self.request("/api/account/stats", {"last": last, "from_date": from_date, "to_date": to_date})

    # -- upload ------------------------------------------------------------------------------

    def upload_server(self):
        """The URL a file is POSTed to (multipart field `file`)."""
        return self.request("/api/upload/server")

    def upload_token(self, folder_id=None, ttl=None, any_file=False):
        """A short-lived token for uploads from a browser (upload widget). Videos only, with any_file every kind of file."""
        return self.request("/api/upload/token", {"fld_id": folder_id, "ttl": ttl, "files": 1 if any_file else None})

    def upload(self, path, title=None, folder_id=None, chunked=None, progress=None):
        """Upload a local file and return its file info (with `file_code`).

        Files above 64 MB (or with chunked=True) use the resumable upload, which continues an
        interrupted upload of the same file. `progress(sent_bytes, total_bytes)` is called as it goes.
        """
        size = os.path.getsize(path)
        if chunked is None:
            chunked = size > CHUNKED_THRESHOLD
        if chunked:
            return self.upload_chunked(path, title=title, folder_id=folder_id, progress=progress)

        url = self.upload_server()
        boundary = "----filehost" + uuid.uuid4().hex
        name = os.path.basename(path)
        ctype = mimetypes.guess_type(name)[0] or "application/octet-stream"
        parts = []
        for field, value in _clean({"title": title, "fld_id": folder_id}).items():
            parts.append(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n" % (boundary, field, value)).encode("utf-8"))
        head = ("--%s\r\nContent-Disposition: form-data; name=\"file\"; filename=\"%s\"\r\nContent-Type: %s\r\n\r\n"
                % (boundary, name.replace('"', ""), ctype)).encode("utf-8")
        with open(path, "rb") as fh:
            data = b"".join(parts) + head + fh.read() + ("\r\n--%s--\r\n" % boundary).encode("ascii")
        body = self._send(url, "POST", data, {"Content-Type": "multipart/form-data; boundary=" + boundary})
        if progress:
            progress(size, size)
        result = body.get("result")
        return result[0] if isinstance(result, list) and result else result

    def upload_chunked(self, path, title=None, folder_id=None, progress=None):
        """Resumable upload in parts. Starting it again for the same file continues where it stopped."""
        size = os.path.getsize(path)
        params = _clean({"name": os.path.basename(path), "size": size, "modified": int(os.path.getmtime(path)),
                         "title": title, "folder_id": folder_id})
        state = self._send(self._url("/api/uploads/chunked"), "POST", urllib.parse.urlencode(params).encode("ascii"),
                           {"Content-Type": "application/x-www-form-urlencoded"}, envelope=False)
        upload_id, chunk = state["upload_id"], int(state["chunk_bytes"])
        # Parts may go straight to the upload host (chunk_url), authorized by chunk_token; all to one
        # URL, the index in X-Chunk-Index.
        part_url = (state.get("chunk_url") or self._url("/api/uploads/chunked/%s/" % upload_id)) + "chunk"
        part_headers = {"Content-Type": "application/octet-stream"}
        if state.get("chunk_token"):
            part_headers["X-Upload-Token"] = state["chunk_token"]
        queue = list(state.get("missing") or [])
        before = sent = size - sum(min(chunk, size - i * chunk) for i in queue)
        if progress:
            progress(sent, size)

        def send_part(index, data):
            self._send(part_url, "POST", data, dict(part_headers, **{"X-Chunk-Index": str(index)}), envelope=False)
            return len(data)

        # Parts in parallel: 3, more on a fast line (about 3 s of sending queued, at most 8).
        started = time.monotonic()
        with open(path, "rb") as fh, concurrent.futures.ThreadPoolExecutor(max_workers=CHUNK_PARALLEL_MAX) as pool:
            running = set()
            while queue or running:
                rate = (sent - before) / max(0.5, time.monotonic() - started)
                target = max(CHUNK_PARALLEL, min(CHUNK_PARALLEL_MAX, -(-int(rate * 3) // chunk) + 2))
                while queue and len(running) < target:
                    index = queue.pop(0)
                    fh.seek(index * chunk)
                    running.add(pool.submit(send_part, index, fh.read(chunk)))
                finished, running = concurrent.futures.wait(running, return_when=concurrent.futures.FIRST_COMPLETED)
                for future in finished:
                    try:
                        sent += future.result()
                    except BaseException:
                        for other in running:
                            other.cancel()
                        raise
                    if progress:
                        progress(sent, size)
        done = self._send(self._url("/api/uploads/chunked/%s/complete" % upload_id), "POST", b"", envelope=False)
        done.setdefault("file_code", done.get("code"))
        return done

    def clone(self, file_code, folder_id=None):
        """Copy your own file, or another user's public file when the owner allows copies."""
        return self.request("/api/file/clone", {"file_code": file_code, "fld_id": folder_id})

    # -- remote upload -----------------------------------------------------------------------

    def remote_upload(self, url, folder_id=None, title=None):
        """Import a file from a public http(s) address. Returns the transfer code to poll."""
        return self.request("/api/upload/url", {"url": url, "fld_id": folder_id, "new_title": title})

    def remote_list(self):
        return self.request("/api/urlupload/list")

    def remote_status(self, code):
        return self.request("/api/urlupload/status", {"file_code": code})

    def remote_slots(self):
        return self.request("/api/urlupload/slots")

    def remote_restart_errors(self):
        return self.request("/api/urlupload/actions", {"restart_errors": 1})

    def remote_clear_errors(self):
        return self.request("/api/urlupload/actions", {"clear_errors": 1})

    def remote_clear_all(self):
        return self.request("/api/urlupload/actions", {"clear_all": 1})

    def remote_delete(self, code):
        return self.request("/api/urlupload/actions", {"delete_code": code})

    # -- folders -----------------------------------------------------------------------------

    def folder_create(self, name, parent_id=None):
        return self.request("/api/folder/create", {"name": name, "parent_id": parent_id})

    def folder_rename(self, folder_id, name):
        return self.request("/api/folder/rename", {"fld_id": folder_id, "name": name})

    def folder_list(self, folder_id=None, only_folders=None):
        return self.request("/api/folder/list", {"fld_id": folder_id, "only_folders": only_folders})

    def folder_delete(self, folder_id):
        return self.request("/api/folder/delete", {"fld_id": folder_id})

    # -- files -------------------------------------------------------------------------------

    def file_list(self, page=None, per_page=None, folder_id=None, created=None):
        return self.request("/api/file/list", {"page": page, "per_page": per_page, "fld_id": folder_id, "created": created})

    def iter_files(self, per_page=200, folder_id=None, created=None):
        """Every file, page by page."""
        page = 1
        while True:
            result = self.file_list(page=page, per_page=per_page, folder_id=folder_id, created=created) or {}
            for f in result.get("files") or []:
                yield f
            if page >= int(result.get("total_pages") or 1):
                return
            page += 1

    def file_check(self, file_codes):
        return self.request("/api/file/check", {"file_code": _codes(file_codes)})

    def file_info(self, file_codes):
        return self.request("/api/file/info", {"file_code": _codes(file_codes)})

    def file_image(self, file_codes):
        return self.request("/api/file/image", {"file_code": _codes(file_codes)})

    def file_rename(self, file_code, title):
        return self.request("/api/file/rename", {"file_code": file_code, "title": title})

    def file_move(self, file_code, folder_id):
        return self.request("/api/file/move", {"file_code": file_code, "fld_id": folder_id})

    def file_delete(self, file_codes):
        return self.request("/api/file/delete", {"file_code": _codes(file_codes)})

    def search(self, search_term, page=None, per_page=None, folder_id=None):
        return self.request("/api/search/videos", {"search_term": search_term, "page": page, "per_page": per_page, "fld_id": folder_id})

    # -- helpers -----------------------------------------------------------------------------

    def wait_until_ready(self, file_code, timeout=3600, interval=10):
        """Poll file info until the video can be played (canplay = 1). Returns the file info."""
        end = time.time() + timeout
        while True:
            info = self.file_info(file_code)
            info = info[0] if isinstance(info, list) and info else info
            if info and str(info.get("canplay")) == "1":
                return info
            if time.time() > end:
                raise FileHostError("The video was not ready within %d seconds." % timeout)
            time.sleep(interval)

    def embed_url(self, file_code, poster=None, subtitles=None, subtitle_json=None):
        """Embed player address with an optional remote poster and subtitles [(url, label), ...]."""
        params = {"c_poster": poster, "subtitle_json": subtitle_json}
        for i, (url, label) in enumerate(subtitles or [], 1):
            params["c%d_file" % i] = url
            params["c%d_label" % i] = label
        return self._url("/e/" + urllib.parse.quote(file_code), params)


def verify_webhook(body, signature_header, secret, tolerance=300):
    """Check the X-FileHost-Signature header of a webhook and return the decoded event.

    `body` is the raw request body (bytes or str). Raises FileHostError when the signature is wrong
    or older than `tolerance` seconds.
    """
    if isinstance(body, str):
        body = body.encode("utf-8")
    parts = dict(p.split("=", 1) for p in (signature_header or "").split(",") if "=" in p)
    t, sig = parts.get("t", ""), parts.get("v1", "")
    expected = hmac.new(secret.encode("utf-8"), t.encode("ascii", "ignore") + b"." + body, hashlib.sha256).hexdigest()
    if not t.isdigit() or not hmac.compare_digest(expected, sig) or abs(time.time() - int(t)) > tolerance:
        raise FileHostError("Invalid webhook signature.", 400)
    return json.loads(body.decode("utf-8"))

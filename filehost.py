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
import http.client
import io
import json
import mimetypes
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

__version__ = "1.0.5"
__all__ = ["FileHost", "FileHostError", "verify_webhook"]

DEFAULT_BASE_URL = "https://api.filehost.net"
# Files above this size go through the resumable (chunked) upload.
CHUNKED_THRESHOLD = 64 * 1024 * 1024
# Parts of a resumable upload sent at once: at least, and at most on a fast line.
CHUNK_PARALLEL = 6
CHUNK_PARALLEL_MAX = 16
# Longest Retry-After waited for; a longer one is raised, with retry_after, for the caller to decide.
MAX_RETRY_WAIT = 300
# A finished upload is asked for this long while the server works on it or cannot be reached.
FINISH_WAIT = 900
# What the system may hold of a body after Python handed it over, and the slowest line it goes out on (bytes a second).
_SEND_BUFFER = 16 * 1024 * 1024
_SLOWEST_LINE = 32 * 1024
_GATEWAY = (502, 504, 520, 521, 522, 523, 524)


class _SlowLine:
    """A connection that waits longer for the answer to a large body: the end of it may still be on its way."""

    _bytes = 0

    def request(self, method, url, body=None, headers={}, **options):
        self._bytes = int(headers.get("Content-Length") or 0)
        super().request(method, url, body, headers, **options)

    def getresponse(self):
        if self.sock is not None and self._bytes:
            self.sock.settimeout(self.timeout + min(self._bytes, _SEND_BUFFER) / _SLOWEST_LINE)
        return super().getresponse()


class _HTTPConnection(_SlowLine, http.client.HTTPConnection):
    pass


class _HTTPSConnection(_SlowLine, http.client.HTTPSConnection):
    pass


class _HTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):
        return self.do_open(_HTTPConnection, req)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req):
        return self.do_open(_HTTPSConnection, req, context=self._context)


# Proxies from the environment work as with urlopen().
_OPENER = urllib.request.build_opener(_HTTPHandler, _HTTPSHandler)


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

    def __init__(self, api_key=None, base_url=None, timeout=60, max_retries=3, user_agent=None, retry_delay=1.0):
        self.api_key = api_key or os.environ.get("FILEHOST_API_KEY", "")
        if not self.api_key:
            raise ValueError("An API key is required (Settings > API on filehost.net, or FILEHOST_API_KEY).")
        self.base_url = (base_url or os.environ.get("FILEHOST_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        # Seconds, the unit of the pauses between retries.
        self.retry_delay = retry_delay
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

    def _send(self, url, method="GET", data=None, headers=None, envelope=True, repeat=True, retries=None, send_key=True,
              max_wait=MAX_RETRY_WAIT):
        """One HTTP request. Retries on 429/503 and, unless `repeat` is false (a call that must not
        run twice), on network errors, timeouts and gateway errors. Returns the decoded JSON.

        `timeout` limits standing still, not the whole request: a body goes out in small blocks. On a slow
        line the end of it is still on its way while the answer is waited for, so that gets time too.
        """
        retries = self.max_retries if retries is None else retries
        attempt = 0
        while True:
            req = urllib.request.Request(url, data=None if data is None else io.BytesIO(data), method=method)
            if data is not None:
                req.add_header("Content-Length", str(len(data)))
            if send_key:
                req.add_header("X-API-Key", self.api_key)
            req.add_header("Accept", "application/json")
            req.add_header("User-Agent", self.user_agent)
            for k, v in (headers or {}).items():
                req.add_header(k, v)
            status, body, retry_after = 0, None, None
            backoff = min(2 ** (attempt + 1), 30) * self.retry_delay
            try:
                try:
                    with _OPENER.open(req, timeout=self.timeout) as res:
                        status = res.status
                        self._remember_limits(res.headers)
                        raw = res.read()
                except urllib.error.HTTPError as e:
                    status = e.code
                    self._remember_limits(e.headers)
                    retry_after = e.headers.get("Retry-After") if e.headers else None
                    raw = e.read()
            except (urllib.error.URLError, http.client.HTTPException, OSError) as e:
                if repeat and attempt < retries:
                    attempt += 1
                    time.sleep(backoff)
                    continue
                note = "" if repeat else ". The request may have reached the server: check before sending it again."
                raise FileHostError("Network error: %s%s" % (getattr(e, "reason", e), note))

            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
            except ValueError:
                body = {"msg": raw[:200].decode("utf-8", "replace")}
            info = body if isinstance(body, dict) else {}

            if attempt < retries:
                # "wait" (a full encoding queue) is for the caller: it has its own longest wait.
                busy = (status == 429 and info.get("status") != "wait") or status == 503
                asked = retry_after or info.get("retry_after")
                wait = int(asked) if busy and str(asked).isdigit() and int(asked) > 0 else backoff
                if (busy and wait <= max_wait) or (repeat and status in _GATEWAY):
                    attempt += 1
                    time.sleep(wait)
                    continue

            if status >= 400 or (envelope and isinstance(info.get("status"), int) and info["status"] >= 400):
                msg = info.get("msg") or info.get("message") or "Request failed"
                raise FileHostError(msg, status or info.get("status", 0), body, retry_after)
            if not envelope and info.get("status") == "fail":
                raise FileHostError(info.get("message") or "Request failed", status, body)
            return body

    def _remember_limits(self, headers):
        if headers:
            self.rate_limit = {k: v for k, v in headers.items() if k.lower().startswith(("x-ratelimit", "x-upload"))}

    def request(self, path, params=None, repeat=True):
        """GET any API path ("/api/file/info") and return the `result` of the answer."""
        body = self._send(self._url(path, params), repeat=repeat)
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

    def upload(self, path, title=None, folder_id=None, chunked=None, progress=None, queue_timeout=3600, on_start=None):
        """Upload a local file and return its file info (with `file_code`).

        Files above 64 MB (or with chunked=True) use the resumable upload, which continues an
        interrupted upload of the same file. `progress(sent_bytes, total_bytes)` is called as it goes.
        `queue_timeout`: seconds to wait while the account's encoding queue is full, 0 = fail at once.
        `on_start(upload_id)` is called when a resumable upload starts, for cancel_upload().
        """
        with open(path, "rb"):  # a missing or unreadable file fails before any request
            size = os.path.getsize(path)
        if chunked is None:
            chunked = size > CHUNKED_THRESHOLD
        if chunked:
            return self.upload_chunked(path, title=title, folder_id=folder_id, progress=progress,
                                       queue_timeout=queue_timeout, on_start=on_start)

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
        if progress:
            progress(0, size)
        # Never sent twice on its own: the first one may have been stored.
        body = self._send(url, "POST", data, {"Content-Type": "multipart/form-data; boundary=" + boundary}, repeat=False)
        if progress:
            progress(size, size)
        result = body.get("result")
        return result[0] if isinstance(result, list) and result else result

    def upload_chunked(self, path, title=None, folder_id=None, progress=None, queue_timeout=3600, on_start=None):
        """Resumable upload in parts. Starting it again for the same file continues where it stopped."""
        with open(path, "rb"):
            size = os.path.getsize(path)
        params = _clean({"name": os.path.basename(path), "size": size, "modified": int(os.path.getmtime(path)),
                         "title": title, "folder_id": folder_id})
        state = self._start_upload(urllib.parse.urlencode(params).encode("ascii"), queue_timeout)
        upload_id, chunk = state["upload_id"], int(state["chunk_bytes"])
        if on_start:
            on_start(upload_id)
        own = self._url("/api/uploads/chunked/%s/" % upload_id)
        # Parts may go straight to the upload host (chunk_url), authorized by chunk_token alone; all to
        # one URL, the index in X-Chunk-Index.
        route = {
            "url": (state.get("chunk_url") or own) + "chunk",
            "fallback": state["chunk_url_fallback"] + "chunk" if state.get("chunk_url_fallback") else "",
            "token": (state.get("chunk_token") or "") if state.get("chunk_url") else "",
            "failures": 0,
            "lock": threading.Lock(),
        }

        def send_parts(missing):
            self._send_parts(path, size, chunk, list(missing), route, progress)

        send_parts(state.get("missing") or [])
        done = self._finish_upload(own + "complete", send_parts)
        return self._uploaded_row(done)

    def cancel_upload(self, upload_id):
        """Ends an open resumable upload and drops what was sent of it."""
        self._send(self._url("/api/uploads/chunked/%s/cancel" % urllib.parse.quote(upload_id)), "POST", b"", envelope=False)

    def _start_upload(self, form, queue_timeout):
        """Starts (or resumes) a chunked upload, waiting while the encoding queue is full."""
        end = time.monotonic() + queue_timeout
        while True:
            try:
                return self._send(self._url("/api/uploads/chunked"), "POST", form,
                                  {"Content-Type": "application/x-www-form-urlencoded"}, envelope=False)
            except FileHostError as e:
                if e.status != 429 or not isinstance(e.body, dict) or e.body.get("status") != "wait":
                    raise
                wait = max(1, int(e.body.get("retry_after") or e.retry_after or 60))
                if time.monotonic() + wait > end:
                    raise
                time.sleep(wait)

    def _send_parts(self, path, size, chunk, queue, route, progress):
        before = sent = size - sum(min(chunk, size - i * chunk) for i in queue)
        if progress:
            progress(sent, size)
        stop = threading.Event()

        # Parts in parallel: 6, more on a fast line (about 3 s of sending queued, at most 16).
        started = time.monotonic()
        with open(path, "rb") as fh, concurrent.futures.ThreadPoolExecutor(max_workers=CHUNK_PARALLEL_MAX) as pool:
            running = set()
            try:
                while queue or running:
                    rate = (sent - before) / max(0.5, time.monotonic() - started)
                    target = max(CHUNK_PARALLEL, min(CHUNK_PARALLEL_MAX, -(-int(rate * 3) // chunk) + 2))
                    while queue and len(running) < target:
                        index = queue.pop(0)
                        fh.seek(index * chunk)
                        running.add(pool.submit(self._send_part, route, index, fh.read(chunk), stop))
                    finished, running = concurrent.futures.wait(running, return_when=concurrent.futures.FIRST_COMPLETED)
                    for future in finished:
                        sent += future.result()
                        if progress:
                            progress(sent, size)
            finally:
                # One part failed or the caller interrupted: the others give up.
                stop.set()
                for future in running:
                    future.cancel()

    def _send_part(self, route, index, data, stop):
        """One part, sent again when the line or the server fails; to the fallback host when the first cannot be reached."""
        attempt = 0
        while True:
            url = route["url"]
            headers = {"Content-Type": "application/octet-stream", "X-Chunk-Index": str(index)}
            if route["token"]:
                headers["X-Upload-Token"] = route["token"]
            try:
                self._send(url, "POST", data, headers, envelope=False, retries=0, send_key=not route["token"])
                if url == route["url"]:
                    route["failures"] = 0
                return len(data)
            except FileHostError as e:
                status = e.status
                if not (status in (0, 400, 408, 429) or (status >= 500 and status != 507)):
                    raise
                if status == 0 or (status >= 502 and status != 507):
                    with route["lock"]:
                        if url == route["url"] and route["fallback"] and url != route["fallback"]:
                            route["failures"] += 1
                            if route["failures"] >= 2:
                                route["url"] = route["fallback"]
                if attempt >= self.max_retries:
                    raise
                attempt += 1
                asked = str(e.retry_after)
                wait = min(int(asked), MAX_RETRY_WAIT) if asked.isdigit() and int(asked) > 0 else min(2 ** attempt, 30) * self.retry_delay
                if stop.wait(wait):
                    raise

    def _finish_upload(self, url, resend):
        """Asks the server to finish the upload until it answers.

        Asking again is always safe: once done it answers the stored result again.
        """
        end = time.monotonic() + FINISH_WAIT
        rounds = 0
        while True:
            try:
                return self._send(url, "POST", b"", envelope=False, retries=0)
            except FileHostError as e:
                body = e.body if isinstance(e.body, dict) else {}
                if e.status == 409 and body.get("missing") and rounds < 5:
                    rounds += 1
                    resend(body["missing"])
                    continue
                again = e.status in (0, 429, 503) + _GATEWAY or (e.status == 409 and body.get("state") == "finishing")
                wait = float(body.get("retry_after") or e.retry_after or 0) or 5 * self.retry_delay
                if not again or time.monotonic() + wait > end:
                    raise
                time.sleep(wait)

    def _uploaded_row(self, done):
        """The answer of a finished upload as the same row a small upload returns. Never fails: the file is stored."""
        code = done.get("code")
        row = None
        try:
            body = self._send(self._url("/api/file/info", {"file_code": code}), retries=min(1, self.max_retries), max_wait=10)
            row = next((r for r in body.get("result") or [] if r.get("file_code") == code), None)
        except FileHostError:
            pass  # the links of the upload's own answer below
        if row is None:
            file = (done.get("file") or {}) if done.get("kind") == "file" else None
            video = done.get("video") or {}
            page = (file.get("url") if file is not None else video.get("watch_url")) or ""
            row = {
                "file_code": code, "filecode": code, "type": "file" if file is not None else "video",
                "title": (file.get("name") if file is not None else video.get("title")) or "",
                "download_url": page, "protected_dl": page, "protected_embed": video.get("embed_url") or "", "status": 200,
            }
        result = dict(done)
        result.update(row)
        result["file_code"] = code
        return result

    def clone(self, file_code, folder_id=None):
        """Copy your own file, or another user's public file when the owner allows copies."""
        return self.request("/api/file/clone", {"file_code": file_code, "fld_id": folder_id}, repeat=False)

    # -- remote upload -----------------------------------------------------------------------

    def remote_upload(self, url, folder_id=None, title=None):
        """Import a file from a public http(s) address. Returns the transfer code to poll."""
        return self.request("/api/upload/url", {"url": url, "fld_id": folder_id, "new_title": title}, repeat=False)

    def remote_list(self):
        return self.request("/api/urlupload/list")

    def remote_status(self, code):
        return self.request("/api/urlupload/status", {"file_code": code})

    def remote_slots(self):
        """{total_slots, used_slots}"""
        body = self._send(self._url("/api/urlupload/slots"))
        return {"total_slots": body.get("total_slots"), "used_slots": body.get("used_slots")}

    def _remote_action(self, params):
        return self._send(self._url("/api/urlupload/actions", params)).get("msg")

    def remote_restart_errors(self):
        """This and the actions below return the server's message."""
        return self._remote_action({"restart_errors": 1})

    def remote_clear_errors(self):
        return self._remote_action({"clear_errors": 1})

    def remote_clear_all(self):
        return self._remote_action({"clear_all": 1})

    def remote_delete(self, code):
        return self._remote_action({"delete_code": code})

    # -- folders -----------------------------------------------------------------------------

    def folder_create(self, name, parent_id=None, type=None):
        """type="file" here and below: the folders of files that are not videos, and those files."""
        return self.request("/api/folder/create", {"name": name, "parent_id": parent_id, "type": type}, repeat=False)

    def folder_rename(self, folder_id, name):
        return self.request("/api/folder/rename", {"fld_id": folder_id, "name": name})

    def folder_list(self, folder_id=None, only_folders=None, type=None):
        return self.request("/api/folder/list", {"fld_id": folder_id, "only_folders": only_folders, "type": type})

    def folder_delete(self, folder_id):
        return self.request("/api/folder/delete", {"fld_id": folder_id})

    # -- files -------------------------------------------------------------------------------

    def file_list(self, page=None, per_page=None, folder_id=None, created=None, type=None):
        return self.request("/api/file/list", {"page": page, "per_page": per_page, "fld_id": folder_id, "created": created, "type": type})

    def iter_files(self, per_page=200, folder_id=None, created=None, type=None):
        """Every file, page by page."""
        page = 1
        while True:
            result = self.file_list(page=page, per_page=per_page, folder_id=folder_id, created=created, type=type) or {}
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

    def search(self, search_term, page=None, per_page=None, folder_id=None, type=None):
        return self.request("/api/search/videos", {"search_term": search_term, "page": page, "per_page": per_page, "fld_id": folder_id, "type": type})

    # -- helpers -----------------------------------------------------------------------------

    def wait_until_ready(self, file_code, timeout=3600, interval=10):
        """Poll until the video can be played (canplay = 1). Returns the file info.

        A file that is not a video is ready at once, a video that failed raises. The pause grows from
        `interval` to a minute to spare the call limit.
        """
        end = time.time() + timeout
        pause = interval
        while True:
            try:
                info = self.file_info(file_code)
                info = info[0] if isinstance(info, list) and info else info
                if info and (info.get("type") == "file" or str(info.get("canplay")) == "1"):
                    return info
                check = self.file_check(file_code)
                if check and check[0].get("status") == "Error":
                    raise FileHostError("The video could not be processed.", 0, info)
            except FileHostError as e:
                if e.status != 429:
                    raise
                pause = max(pause, int(e.retry_after) if str(e.retry_after).isdigit() else 0)
            if time.time() > end:
                raise FileHostError("The video was not ready within %d seconds." % timeout)
            time.sleep(pause)
            pause = min(pause * 1.5, max(interval, 60))

    def embed_url(self, file_code, poster=None, subtitles=None, subtitle_json=None):
        """Embed player address with an optional remote poster and subtitles [(url, label), ...]."""
        params = {"c_poster": poster, "subtitle_json": subtitle_json}
        for i, (url, label) in enumerate(subtitles or [], 1):
            params["c%d_file" % i] = url
            params["c%d_label" % i] = label
        # The player is on the site, not on the API host.
        site = re.sub(r"^(https?://)api\.", r"\1", self.base_url, flags=re.I)
        return self._url(site + "/e/" + urllib.parse.quote(file_code), params)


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

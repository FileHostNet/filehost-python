# FileHost.net Python client

Official client for the [FileHost.net](https://filehost.net) API: upload videos and files (large files resumably), import from URLs, manage files and folders, read views and earnings, and check webhook signatures. One module, no dependencies, Python 3.8+.

```
pip install filehost
```

```python
from filehost import FileHost, FileHostError

fh = FileHost("YOUR_API_KEY")  # or set FILEHOST_API_KEY; keys are in Settings > API

video = fh.upload("movie.mp4", title="My movie")   # files above 64 MB are sent resumably
print(video["file_code"], video["download_url"])

transfer = fh.remote_upload("https://example.com/video.mp4")
print(fh.remote_status(transfer["filecode"]))

for f in fh.iter_files():
    print(f["file_code"], f["title"], f["views"])
```

Errors raise `FileHostError` with `status` (the HTTP status) and `message`. Rate limits (429) and busy servers (503) are retried after the `Retry-After` time.

`upload()` takes `progress(sent, total)`, `queue_timeout` (seconds to wait while your encoding queue is full, default 3600, 0 = not at all) and `on_start(upload_id)`, whose id `cancel_upload()` takes. Files that are not videos: pass `type="file"` to `file_list`, `iter_files`, `search`, `folder_list` and `folder_create`.

Webhooks:

```python
from filehost import verify_webhook

event = verify_webhook(raw_body, headers["X-FileHost-Signature"], "whsec_...")
```

Reference: https://filehost.net/api-docs · OpenAPI: https://filehost.net/openapi.json

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from main import app as _fastapi_app  # noqa: E402,F401


class _StripApiPrefix:
    """Vercel now routes rewrites using the rewritten destination path,
    so requests arrive as /api/index.py/<original-path>. Strip that
    prefix so FastAPI sees the original path."""

    def __init__(self, inner):
        self.inner = inner

    async def __call__(self, scope, receive, send):
        if scope.get("type") == "http":
            if b"debug=1" in scope.get("query_string", b""):
                info = {
                    "path": scope.get("path"),
                    "raw_path": scope.get("raw_path", b"").decode("latin-1") if isinstance(scope.get("raw_path"), (bytes, bytearray)) else scope.get("raw_path"),
                    "root_path": scope.get("root_path"),
                    "method": scope.get("method"),
                    "query_string": scope.get("query_string", b"").decode("latin-1"),
                    "headers": {k.decode("latin-1"): v.decode("latin-1") for k, v in scope.get("headers", [])},
                }
                body = json.dumps(info).encode()
                await send({"type": "http.response.start", "status": 200, "headers": [[b"content-type", b"application/json"]]})
                await send({"type": "http.response.body", "body": body})
                return
            path = scope.get("path", "")
            if path == "/api/index.py":
                scope["path"] = "/"
            elif path.startswith("/api/index.py/"):
                scope["path"] = path[len("/api/index.py"):]
            raw = scope.get("raw_path")
            if isinstance(raw, (bytes, bytearray)):
                raw_path = raw.decode("latin-1")
                if raw_path == "/api/index.py":
                    scope["raw_path"] = b"/"
                elif raw_path.startswith("/api/index.py/"):
                    scope["raw_path"] = raw_path[len("/api/index.py"):].encode("latin-1")
        await self.inner(scope, receive, send)


app = _StripApiPrefix(_fastapi_app)

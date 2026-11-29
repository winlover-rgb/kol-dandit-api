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

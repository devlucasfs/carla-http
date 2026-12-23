"""The same two routes as a bare ASGI application: a framework, as FastAPI, only adds to it."""
from urllib.parse import parse_qs

TYPE = (b"content-type", b"text/plain; charset=utf-8")


async def app(scope, receive, send):
    if scope["type"] != "http":
        # no "lifespan" here: the servers go on without it
        raise NotImplementedError(scope["type"])
    path, status = scope["path"], 200
    if path == "/hello":
        body = b"hello"
    elif path.startswith("/users/"):
        page = parse_qs(scope["query_string"].decode()).get("page", ["0"])[0]
        body = f"user {int(path[7:])} page {int(page)}".encode()
    else:
        status, body = 404, b""
    await send({"type": "http.response.start", "status": status,
                "headers": [TYPE, (b"content-length", str(len(body)).encode())]})
    await send({"type": "http.response.body", "body": body})

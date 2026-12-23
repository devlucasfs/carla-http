// The same two routes with Bun.serve: HTTP/1.1, and HTTP/3 with TLS. It has no HTTP/2, which is
// measured with ../node/main.js running in Bun. Several processes share the port.
const [, , mode, port, workers] = process.argv;

if (+workers > 1) {
    const children = Array.from({ length: +workers }, () =>
        Bun.spawn([process.execPath, import.meta.path, mode, port, "0"], { stdout: "ignore", stderr: "inherit" }));
    await Promise.all(children.map((child) => child.exited));
} else {
    const headers = { "content-type": "text/plain; charset=utf-8" };
    Bun.serve({
        port: +port, hostname: "127.0.0.1", reusePort: workers === "0",
        ...(mode === "h1" ? {} : { http3: true, tls: { cert: Bun.file("cert.pem"), key: Bun.file("key.pem") } }),
        routes: {
            "/hello": () => new Response("hello", { headers }),
            "/users/:id": (request) => {
                const url = request.url, at = url.indexOf("?");
                const query = new URLSearchParams(at < 0 ? "" : url.slice(at + 1));
                return new Response(`user ${parseInt(request.params.id, 10)} page ${parseInt(query.get("page"), 10)}`, { headers });
            },
        },
        fetch: () => new Response(null, { status: 404 }),
    });
}

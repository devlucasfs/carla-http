// The same two routes with the modules of Node, also run by Bun for HTTP/2. `cluster`: one process for each CPU it can use.
const cluster = require("node:cluster"), os = require("node:os"), fs = require("node:fs");
const [, , mode, port, workers] = process.argv;

if (+workers > 1 && cluster.isPrimary) {
    for (let i = 0; i < +workers; i++) cluster.fork();
} else {
    const answer = (url) => {
        if (url === "/hello") return "hello";
        const at = url.indexOf("?"), path = at < 0 ? url : url.slice(0, at);
        if (!path.startsWith("/users/")) return null;
        const query = new URLSearchParams(at < 0 ? "" : url.slice(at + 1));
        return `user ${parseInt(path.slice(7), 10)} page ${parseInt(query.get("page"), 10)}`;
    };
    const type = "text/plain; charset=utf-8";
    if (mode === "h1") {
        require("node:http").createServer((request, response) => {
            const text = answer(request.url);
            if (text === null) { response.writeHead(404).end(); return; }
            response.writeHead(200, { "content-type": type, "content-length": Buffer.byteLength(text) });
            response.end(text);
        }).listen(+port, "127.0.0.1");
    } else {
        // the `stream` event is the fast way, without the objects that imitate HTTP/1.1
        const server = require("node:http2").createSecureServer({
            cert: fs.readFileSync("cert.pem"), key: fs.readFileSync("key.pem"),
        });
        server.on("stream", (stream, headers) => {
            const text = answer(headers[":path"]);
            if (text === null) { stream.respond({ ":status": 404 }, { endStream: true }); return; }
            stream.respond({ ":status": 200, "content-type": type, "content-length": Buffer.byteLength(text) });
            stream.end(text);
        });
        // "0": one of several processes of Bun, whose `cluster` can't share a port here
        server.listen({ port: +port, host: "127.0.0.1", reusePort: workers === "0" });
    }
}

# carla-http

HTTP/1.1, HTTP/2, HTTP/3 and WebSocket on the same port, for Linux and Windows, all of it in Carla.

```carla
..@import("./../libs/carla-http.h.crl");

void hello = fn(http_req req, http_wri res) { res.textf("hello, %", req.param("name")); }

@_start
int main = fn() {
    if var server, err := http_server.init(3000, true); err != nil : return 1;
    server.add_service(GET, "/hello/:name", ::hello);
    server.run();
    0
}
```

`include.h.crl` is the whole library: `carla pkg -i devlucasfs@carla-http`, or copy it to your project. Its comments explain each function, and `example/` and `tests/src/main.crl` use most of them.

## What it needs

| Server | What it speaks |
| --- | --- |
| `http_server.init(port, debug)` | HTTP/1.1, and HTTP/2 without TLS |
| `http_server.init_dev(port, debug)` | HTTP/3, HTTP/2 and HTTP/1.1, with a certificate made now |
| `http_server.init_tls(host, port, cert, key, debug)` | The same, with your certificate |

The last two need OpenSSL 3.5 or newer, only for the ciphers and the TLS handshake. QUIC, HPACK, QPACK and the rest are here. In the `target.eva`:

| System | `init` | `init_dev` and `init_tls` |
| --- | --- | --- |
| Linux | Nothing: the program is a static binary | `libs: "shared:ssl,shared:crypto,shared:c"` |
| Windows | `libs: "shared:ws2_32,shared:ntdll"` | `libs: "shared:ws2_32,shared:ntdll,shared:ssl,shared:crypto"`, with the DLLs of OpenSSL beside the program |

## How it works

- **A loop for each processor**, with `epoll` on Linux, and a completion port with the driver of the sockets on Windows. A service runs in the thread of its loop, and it can still wait for as long as it wants: when it takes more than a moment, another thread takes the loop. What two services change needs a `mutex` or an `atomic!`.
- **The memory is of the threads**, and not of the connections. One that is only open keeps almost nothing.

## Speed

Requests per second, with `/users/:id?page=N`, against axum 0.8 (HTTP/3: its router over quinn and h3), and the most memory that each one used, in MB. The median of 5 rounds of 3 seconds, in a Ryzen 5 4600G with Linux, with half of the cores for the server and half for the client:

| Test | carla-http | axum | | MB | axum, MB |
| --- | --- | --- | --- | --- | --- |
| HTTP/1.1, 512 connections | 497,116 | 321,395 | 1.5x | 2.6 | 10.9 |
| HTTP/1.1, 16 requests at a time | 3,060,228 | 530,901 | 5.8x | | |
| HTTP/2 with TLS | 3,093,166 | 733,919 | 4.2x | 15.8 | 10.3 |
| HTTP/3 | 291,029 | 210,871 | 1.4x | 11.2 | 10.7 |

In HTTP/3 it is the client that can't ask for more: for each request, the server uses 9.4 µs of processor, and axum 21.6 µs. `python3 bench/run.py` measures it again, with the programs already built in `bench/build`. The client (`bench/load`) and axum are Rust programs of the benchmark, and not parts of the library.

## Tests

`tests/run.sh` uses curl and Node, and then `tests/edge/edge.py`: hidden requests, slow clients, junk, and packets that are lost, repeated and out of order.

## What isn't here

0-RTT, server push, and pacing of the packets of QUIC. Who needs `Retry` against floods should have a proxy before it.

Windows passes the same hostile tests in Wine, and wasn't tried in a real one yet. There, HTTP/3 has one socket for all of the loops, so it is slower than on Linux. ARM64 has its system calls written, but was never tested.

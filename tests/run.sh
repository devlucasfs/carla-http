#!/usr/bin/env bash
# Builds everything and tests it: the core with its own tests, and then the Carla programs
# with curl (HTTP/3, HTTP/2, HTTP/1.1) and the WebSocket of Node.
#
#     ./run.sh          everything
#     ./run.sh --quick  only the Carla part, with the libs/libcarla_http.so that is there
#
# It needs cargo, carla, openssl, node 22+ and a curl with HTTP/3.
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
pids=()
trap 'for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done; rm -rf "$work"' EXIT

if [ "${1:-}" != --quick ]; then
    (cd ../lib && cargo test && cargo build --release)
    out=$(cd ../lib && cargo metadata --format-version 1 --no-deps | node -p 'JSON.parse(fs.readFileSync(0)).target_directory')
    install -m 755 "$out/release/libcarla_http.so" libs/libcarla_http.so
fi

failures=0
check() { # name, expected, got
    if [ "$2" == "$3" ]; then echo "ok    $1"
    else echo "FAIL  $1"; echo "      expected: $2"; echo "      got:      $3"; failures=$((failures + 1)); fi
}

bin=target/x86_64-linux/native-bin/bin
rm -f "$bin"; carla build -m e2e/tls.crl > "$work/build.log" || true
[ -x "$bin" ] || { cat "$work/build.log"; exit 1; }
cp "$bin" "$work/tls"
rm -f "$bin"; carla build > "$work/build.log" || true
[ -x "$bin" ] || { cat "$work/build.log"; exit 1; }
cp "$bin" "$work/main"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
    -subj /CN=localhost -addext subjectAltName=DNS:localhost \
    -keyout "$work/key.pem" -out "$work/cert.pem" 2> /dev/null

export LD_LIBRARY_PATH="$PWD/libs"
"$work/main" > "$work/main.log" 2>&1 & pids+=($!); main=$!
(cd "$work" && exec ./tls) > "$work/tls.log" 2>&1 & pids+=($!); tls=$!
ready() { curl -sk -m 1 -o /dev/null --retry 20 --retry-connrefused --retry-delay 0 --retry-max-time 5 "$1"; }
ready https://localhost:3002/ && ready https://localhost:3003/ \
    || { cat "$work"/*.log; echo "The servers didn't start: are the ports 3002 and 3003 free?"; exit 1; }
kill -0 "$main" && kill -0 "$tls" || { echo "Something else is using the ports 3002 or 3003"; exit 1; }

u=https://localhost:3002
get() { curl -sk -m 5 "$@" || true; }
for v in 3-only 2 1.1; do
    n=${v%-only}
    check "HTTP/$n" "<h1>Carla</h1><p>You are using HTTP/$n</p> $n 200" "$(get --http$v $u/ -w ' %{http_version} %{http_code}')"
done
h3="get --http3-only"
check "body and query"       "POST /echo (a=1) over HTTP/3: oi" "$($h3 "$u/echo?a=1" -d oi)"
check "header"               "Carla"     "$($h3 $u/echo -o /dev/null -w '%header{x-powered-by}')"
check "middleware rewrites"  "POST /middleware () over HTTP/3: Sent by middleware" "$($h3 $u/middleware -d oi)"
check "middleware refuses"   " 401"      "$($h3 $u/private -w ' %{http_code}')"
check "middleware allows"    "200"       "$($h3 $u/private -H 'x-key: 1' -o /dev/null -w '%{http_code}')"
check "status and json"      '{"created":true} 201 application/json' "$($h3 -X PUT $u/item -w ' %{http_code} %{content_type}')"
check "send_raw"             "by hand 202 yes" "$($h3 $u/raw -w ' %{http_code} %header{x-raw}')"
check "404"                  "404"       "$($h3 $u/nothing -o /dev/null -w '%{http_code}')"
check "405"                  "405 GET"   "$($h3 -X DELETE $u/ -o /dev/null -w '%{http_code} %header{allow}')"
check "Alt-Svc"              'h3=":3002"; ma=86400' "$(get --http2 $u/ -o /dev/null -w '%header{alt-svc}')"
check "500 parallel requests" "500 200"  "$($h3 -Z --parallel-max 50 "$u/echo?n=[1-500]" -o /dev/null -w '%{http_code}\n' | sort | uniq -c | xargs)"
check "certificate in a file" "hello"    "$(curl -s -m 5 --http3-only --cacert "$work/cert.pem" https://localhost:3003/)"

check "route and query"      "user 7 page 2 fields a b" "$($h3 "$u/users/7?page=2&fields=a+b")"
check "missing query"        "Which \`fields\`? 400" "$($h3 $u/users/7 -w ' %{http_code}')"
check "json body"            "Ana (30) b" "$($h3 $u/users -d '{"user":{"name":"Ana","tags":["a","b"]},"age":30}')"
check "json without the name" '{"error":"user.name"} 422' "$($h3 $u/users -d '{"user":1}' -w ' %{http_code}')"
check "json without a tag"   "Bia (0) no tag" "$($h3 $u/users -d '{"user":{"name":"Bia"}}')"
check "cookie"               "session=Ana; Path=/; HttpOnly; SameSite=Lax; Max-Age=3600; Secure" \
    "$($h3 $u/users -d '{"user":{"name":"Ana"}}' -o /dev/null -w '%header{set-cookie}')"
head -c 70000 /dev/urandom > "$work/photo.png"
check "upload"               "my cat: cat.png (image/png), 70000 bytes" \
    "$($h3 $u/photo --form-string 'title=my cat' -F "photo=@$work/photo.png;filename=cat.png")"
$h3 $u/source -o "$work/source"
check "download"             "same" "$(cmp "$work/source" src/main.crl && echo same)"
check "folder"               "200 text/html; charset=utf-8" "$($h3 $u/static/ -o /dev/null -w '%{http_code} %{content_type}')"
check "folder keeps the rest" "404 404" "$($h3 --path-as-is $u/static/../run.sh -o /dev/null -w '%{http_code}') $($h3 $u/static/%2e%2e/run.sh -o /dev/null -w '%{http_code}')"
check "events"               "$(printf 'event: tick\ndata: 1 of 3\n\nevent: tick\ndata: 2 of 3\n\nevent: tick\ndata: 3 of 3')" "$($h3 -N $u/clock)"
check "events come in time"  "yes" "$($h3 -N $u/clock -o /dev/null -w '%{time_starttransfer} %{time_total}' | awk '{ print ($2 - $1 > 0.1) ? "yes" : "no: " $0 }')"
head -c 50000000 /dev/zero > "$work/huge"
check "50 MB in a stream"    "50000000 bytes" "$($h3 -m 20 $u/count -H Expect: -T "$work/huge" -X POST)"

t="get --http3-only -H x-a:1 https://localhost:3003"
check "service[name]"              "1 202"       "$($t/old -w ' %{http_code}')"
check "service[name : req res]"    "1 203"       "$($t/new -w ' %{http_code}')"
check "middleware[name]"           "401"         "$($t/old-refuse -w '%{http_code}')"
check "middleware[name : mid]"     "402"         "$($t/new-refuse -w '%{http_code}')"
check "renaming keeps the fields"  "renamed 200" "$($t/fields -w ' %{http_code}')"
check "methods of req and mid"     "POST /all q=1 HTTP/3 hey 3 1 hey|POST /all q=1 HTTP/3 33 1 1|end yes" \
    "$($t/all?q=1 -d hey -w ' %header{x-mid}')"
check "a middleware answers"       "{} 409 application/json" "$($t/answers -w ' %{http_code} %{content_type}')"
check "redirect"                   "308 /old"    "$($t/moved -w '%{http_code} %header{location}')"
printf 'a\0b\0' > "$work/binary"
check "bytes with NULs"            "61006200 image/png" \
    "$($t/binary --data-binary "@$work/binary" -o "$work/back" -w '%{content_type}' > "$work/type"; od -An -tx1 "$work/back" | tr -d ' \n'; echo " $(cat "$work/type")")"
check "gate closed"                " 401"        "$($t/gate/1?q=1 -w ' %{http_code}')"
check "gate open"                  "hello 200"   "$($t/gate/1?q=1 -b who=me -w ' %{http_code}')"
check "a middleware streams"       "from me"     "$($t/gate/1?q=1\&stream=1 -b who=me)"
check "save"                       "1 0 7 0"     "$($t/saved -d a=7)"
check "textf"                      "nil hey 200 -3 1.5 1 %|a 1" "$($t/formats -d hey)"
check "fast service"               "hello"       "$($t/fast)"
check "saved body"                 "a=7"         "$(cat "$work/body.bin")"
echo '<p>hi</p>' > "$work/page.html"
check "send_file"                  "<p>hi</p> 200 text/html; charset=utf-8" "$($t/file -w ' %{http_code} %{content_type}' | tr -d '\n')"
check "max_body"                   "413"         "$($t/binary -d "$(head -c 101 /dev/zero | tr '\0' a)" -o /dev/null -w '%{http_code}')"

export NODE_TLS_REJECT_UNAUTHORIZED=0 NODE_NO_WARNINGS=1
check "WebSocket" "$(printf 'a Welcome, guest!\nb Welcome, guest!\na guest #1: olá\nb guest #1: olá\na guest #1: b\nb guest #1: b\na closed 1000')" "$(node -e '
const open = (name) => new Promise((done) => {
    const socket = new WebSocket("wss://localhost:3002/chat"), queue = [], waiting = [];
    const put = (text) => waiting.length ? waiting.shift()(text) : queue.push(text);
    socket.onmessage = (event) => put(event.data);
    socket.onclose = (event) => put("closed " + event.code);
    const next = async () => console.log(name, queue.length ? queue.shift() : await new Promise((r) => waiting.push(r)));
    socket.onopen = () => done({ socket, next });
});
setTimeout(() => { console.log("too slow"); process.exit(1); }, 5000);
(async () => {
    const a = await open("a"); await a.next();
    const b = await open("b"); await b.next();
    a.socket.send("olá"); await a.next(); await b.next();
    b.socket.send("b");   await a.next(); await b.next();
    a.socket.send("bye"); await a.next();
    process.exit();
})();')" || true

node -e 'const s = new WebSocket("wss://localhost:3003/control"); s.onmessage = () => s.send("stop"); s.onclose = (e) => process.exit(e.code == 1001 ? 0 : 1); setTimeout(() => process.exit(1), 5000)' \
    && check "stop says goodbye" 1 1 || check "stop says goodbye" 1 0
status=0; timeout 10 tail --pid="$tls" -f /dev/null || true; wait "$tls" || status=$?
check "stop ends the program" "0 closed 1001 stopped" "$status $(xargs < "$work/tls.log")"
check "the server is alive" "200" "$($h3 $u/ -o /dev/null -w '%{http_code}')"

[ "$failures" == 0 ] && echo "All passed" || { echo "$failures failed"; exit 1; }

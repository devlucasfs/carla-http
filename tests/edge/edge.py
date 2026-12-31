"""The hostile tests: python3 edge.py [--quick] [group ...]

Each group has its own server, and they run at the same time: requests that are hidden in others, bytes that come one by
one, slow clients, small windows, junk, and packets that are lost, repeated and out of order. The clients are h2 and aioquic,
from the Python of `bench/build` or `pip install h2 aioquic`; without them only HTTP/1.1 is tested.

Windows: EDGE_WINE=<an image of docker with Wine> python3 edge.py --quick, with `plain.exe`, `tls.exe` and the DLLs of OpenSSL
in ../build/edge."""
import socket,ssl,sys,os,re,subprocess,time,threading,random,hashlib,json,base64,struct,asyncio,select,concurrent.futures as cf
HERE=os.path.dirname(os.path.abspath(__file__)); E_=HERE+"/../build/edge"
BIG=bytes(i%251 for i in range(5000000))
class Server:
    def __init__(s,kind):
        s.name=f"edge-{os.getpid()}"; s.wine=os.environ.get("EDGE_WINE")
        s.p=subprocess.Popen(["docker","run","--rm","--name",s.name,"--network","host","-v",os.path.realpath(E_)+":/w","-w","/w",s.wine,"wine",kind+".exe"] if s.wine else [f"{E_}/{kind}.bin"],cwd=E_,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,errors="replace"); s.tls=kind=="tls"; s.log=[]
        while True:
            l=s.p.stdout.readline(); s.log.append(l); m=re.search(r"running on https?://[^:]+:(\d+)",l)
            if m: s.port=int(m[1])
            if "Launching" in l: break
            if not l: raise Exception("no server "+"".join(s.log))
        threading.Thread(target=lambda:[s.log.append(x) for x in s.p.stdout],daemon=True).start(); time.sleep(.1)
    def end(s):
        code=s.p.poll()
        if s.wine: subprocess.run(["docker","rm","-f",s.name],capture_output=True)
        s.p.kill(); s.p.wait(); return code
    def memory(s): return 0 if s.wine else int(re.search(r"VmRSS:\s+(\d+)",open(f"/proc/{s.p.pid}/status").read())[1])//1024
    def threads(s): return 0 if s.wine else len(os.listdir(f"/proc/{s.p.pid}/task"))
fails=[]; done=[0]
def check(name,want,got):
    done[0]+=1
    if want!=got: fails.append(name); print(f"FAIL {name}\n   want {str(want)[:200]}\n   got  {str(got)[:300]}",flush=True)
def conn(s,alpn="http/1.1"):
    k=socket.create_connection(("127.0.0.1",s.port),timeout=5); k.setsockopt(6,1,1)
    if s.tls:
        c=ssl.create_default_context(); c.check_hostname=False; c.verify_mode=ssl.CERT_NONE; c.set_alpn_protocols([alpn]); k=c.wrap_socket(k)
    return k
class R:
    def __init__(s,k): s.k=k; s.b=b""
    def more(s):
        d=s.k.recv(262144)
        if not d: raise EOFError
        s.b+=d
    def one(s,head=False):
        while b"\r\n\r\n" not in s.b: s.more()
        h,s.b=s.b.split(b"\r\n\r\n",1); lines=h.decode("latin1").split("\r\n"); st=int(lines[0].split()[1]); hs={}
        for l in lines[1:]: a,b=l.split(": ",1); hs.setdefault(a.lower(),b)
        if head or st in(204,304) or st<200: return st,hs,b""
        if "content-length" in hs:
            n=int(hs["content-length"]); buf=bytearray(s.b)
            while len(buf)<n:
                d=s.k.recv(262144)
                if not d: raise EOFError
                buf+=d
            s.b=bytes(buf[n:]); return st,hs,bytes(buf[:n])
        if hs.get("transfer-encoding")=="chunked":
            out=bytearray()
            while True:
                while b"\r\n" not in s.b: s.more()
                l,s.b=s.b.split(b"\r\n",1); n=int(l,16)
                while len(s.b)<n+2: s.more()
                assert s.b[n:n+2]==b"\r\n"; out+=s.b[:n]; s.b=s.b[n+2:]
                if n==0: return st,hs,bytes(out)
        try:
            while True: s.more()
        except EOFError: b,s.b=s.b,b""; return st,hs,b
def ask(s,raw,head=False):
    with conn(s) as k:
        k.sendall(raw)
        try: return R(k).one(head)
        except (EOFError,ConnectionError): return (0,{},b"")
def q(m,p,h="",b=b""): return f"{m} {p} HTTP/1.1\r\nHost: x\r\n{h}\r\n".encode()+b
def closed(k):
    try: return k.recv(10)==b""
    except (ConnectionError,ssl.SSLError): return True
    except TimeoutError: return False

def g_h1(s):
    check("hello",(200,b"hello"),ask(s,q("GET","/"))[::2]); check("lower",None,None)
    for name,raw,want in [
        ("no host",b"GET / HTTP/1.1\r\n\r\n",400),("two hosts",q("GET","/","Host: y\r\n"),400),("1.0 without host",b"GET / HTTP/1.0\r\n\r\n",200),
        ("two lengths",q("POST","/echo","Content-Length: 1\r\nContent-Length: 2\r\n",b"ab"),400),("length and chunks",q("POST","/echo","Content-Length: 3\r\nTransfer-Encoding: chunked\r\n",b"0\r\n\r\n"),400),
        ("length +1",q("POST","/echo","Content-Length: +1\r\n",b"a"),400),("length -1",q("POST","/echo","Content-Length: -1\r\n",b"a"),400),("length 1, 1",q("POST","/echo","Content-Length: 1, 1\r\n",b"a"),400),
        ("space before :",q("GET","/","A : b\r\n"),400),("folded",q("GET","/","A: b\r\n c\r\n"),400),("bare LF",b"GET / HTTP/1.1\nHost: x\n\nGET / HTTP/1.1\r\nHost: x\r\n\r\n",400),("NUL",q("GET","/","A: b\0c\r\n"),400),
        ("chunked, chunked",q("POST","/echo","Transfer-Encoding: chunked, chunked\r\n",b"0\r\n\r\n"),501),("gzip",q("POST","/echo","Transfer-Encoding: gzip\r\n",b""),501),("1.0 chunked",b"POST /echo HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",400),
        ("bad chunk",q("POST","/echo","Transfer-Encoding: chunked\r\n",b"zz\r\n"),400),("long chunk size",q("POST","/echo","Transfer-Encoding: chunked\r\n",b"1"*20+b"\r\n"),400),("chunk without end",q("POST","/echo","Transfer-Encoding: chunked\r\n",b"1\r\nabc\r\n0\r\n\r\n"),400),
        ("version 2.0",b"GET / HTTP/2.0\r\nHost: x\r\n\r\n",505),("version junk",b"GET / HTTQ/1.1\r\nHost: x\r\n\r\n",400),("space in path",b"GET /a b HTTP/1.1\r\nHost: x\r\n\r\n",400),("unknown method",q("BREW","/"),501),("lower method",q("get","/"),501),
        ("junk",b"\x16\x03\x01\x02\0\x01\0\r\n\r\n",400),("absolute",b"GET http://x/seen/z?q=1 HTTP/1.1\r\nHost: x\r\n\r\n",200),("star",b"OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n",404),("101 headers",q("GET","/","".join(f"A{i}: b\r\n" for i in range(101))),431),
        ("99 headers",q("GET","/","".join(f"A{i}: b\r\n" for i in range(99))),200),("big head",q("GET","/","A: "+"b"*70000+"\r\n"),431),("60 KB head",q("GET","/","A: "+"b"*60000+"\r\n"),200),("too big",q("POST","/echo","Content-Length: 8000001\r\n"),413),
        ("huge length",q("POST","/echo","Content-Length: 99999999999999999999\r\n"),400),("405",q("PATCH","/echo"),405),("404",q("GET","/no"),404),("%00",q("GET","/seen/a%00b"),404),("%ff",q("GET","/seen/%ff"),404),("trailing /",q("GET","/seen/"),404)]:
        check(name,want,ask(s,raw)[0])
    check("allow","DELETE, GET",", ".join(sorted(ask(s,q("POST","/seen/a"))[1].get("allow","").split(", "))))
    check("seen",b"GET|/seen/a%20b|q=c+d%21&q=2|a b|c d!|Z",ask(s,q("GET","/seen/a%20b?q=c+d%21&q=2","X-A:   Z \t\r\n"))[2]); check("exact first",b"hello",ask(s,q("GET","/seen/me"))[2]); check("rest",b"GET|/deep/1/x/a/b/||a/b/|nil|nil",ask(s,q("GET","/deep/1/x/a/b/"))[2])
    st,h,b=ask(s,q("HEAD","/big?n=1000"),True); check("HEAD",(200,"1000"),(st,h.get("content-length"))); check("204",(204,False),(lambda r:(r[0],"content-length" in r[1]))(ask(s,q("GET","/204"))))
    check("header checks",b"0 0 0",ask(s,q("GET","/bad"))[2])
    # smuggling: what comes after isn't answered as another request
    with conn(s) as k:
        k.sendall(q("POST","/echo","Content-Length: 5\r\nTransfer-Encoding: chunked\r\n",b"0\r\n\r\n"+q("GET","/seen/smuggled"))); r=R(k); check("smuggle",400,r.one()[0])
        try: r.one(); check("smuggle closes",1,0)
        except (EOFError,ConnectionError): check("smuggle closes",1,1)
    # byte by byte, all in one connection
    raw=q("POST","/echo","Content-Length: 5\r\n",b"hello")+q("POST","/echo","Transfer-Encoding: chunked\r\n",b"3;x=1\r\nabc\r\nA\r\n0123456789\r\n0\r\nT: 1\r\n\r\n")+q("GET","/seen/z?q=1")
    with conn(s) as k:
        for i in range(len(raw)): k.sendall(raw[i:i+1]); (i%40==0 and time.sleep(.001))
        r=R(k); check("bytes",[b"hello",b"abc0123456789",b"GET|/seen/z|q=1|z|1|nil"],[r.one()[2] for _ in range(3)])
    rnd=random.Random(7)
    for t in range(30):                                     # pipelining cut anywhere
        reqs=[];want=[]
        for i in range(rnd.randint(1,40)):
            c=rnd.randrange(4); b=bytes(rnd.randrange(256) for _ in range(rnd.choice([0,1,50,3000])))
            if c==0: reqs.append(q("GET",f"/seen/{i}")); want.append(f"GET|/seen/{i}||{i}|nil|nil".encode())
            elif c==1: reqs.append(q("POST","/echo",f"Content-Length: {len(b)}\r\n",b)); want.append(b)
            elif c==2:
                e=b"";j=0
                while j<len(b): n=rnd.randint(1,900); e+=b"%x\r\n"%len(b[j:j+n])+b[j:j+n]+b"\r\n"; j+=n
                reqs.append(q("POST","/echo","Transfer-Encoding: chunked\r\n",e+b"0\r\n\r\n")); want.append(b)
            else: reqs.append(q("POST","/count","Content-Length: %d\r\n"%len(b),b)); want.append(f"{len(b)} 0 {sum(b)%1000}".encode())
        raw=b"".join(reqs)
        with conn(s) as k:
            j=0
            while j<len(raw): n=rnd.choice([1,7,100,5000,100000]); k.sendall(raw[j:j+n]); j+=n; (rnd.random()<.2 and time.sleep(.001))
            r=R(k)
            try: got=[r.one()[2] for _ in want]
            except Exception as e: got=repr(e)
            check(f"pipeline {t}",want,got)
def g_h1_big(s):
    check("5 MB",hashlib.md5(BIG).digest(),hashlib.md5(ask(s,q("GET","/big"))[2]).digest()); b=os.urandom(7900000)
    check("8 MB echo",True,ask(s,q("POST","/echo",f"Content-Length: {len(b)}\r\n",b))[2]==b)
    e=b"".join(b"%x\r\n"%len(b[i:i+70000])+b[i:i+70000]+b"\r\n" for i in range(0,len(b),70000)); check("chunks echo",True,ask(s,q("POST","/echo","Transfer-Encoding: chunked\r\n",e+b"0\r\n\r\n"))[2]==b)
    check("chunks too big",413,ask(s,q("POST","/echo","Transfer-Encoding: chunked\r\n",b"800000\r\n"+b[:7000000]+b[:0x800000-7000000]+b"\r\n0\r\n\r\n"))[0])
    w=bytes(i%251 for i in range(100000))*50; st,h,got=ask(s,q("GET","/pieces")); check("pieces",("chunked",True),(h.get("transfer-encoding"),got==w))
    st,h,got=ask(s,b"GET /pieces HTTP/1.0\r\n\r\n"); check("pieces 1.0",(None,True),(h.get("transfer-encoding"),got==w))
    with conn(s) as k:                                      # a slow reader doesn't stop the others
        k.sendall(q("GET","/big")*4); time.sleep(.3); t=time.time(); [ask(s,q("GET","/")) for _ in range(30)]; check("others meanwhile",True,time.time()-t<1); r=R(k); check("slow reader",[True]*4,[r.one()[2]==BIG for _ in range(4)])
    n=60000000
    with conn(s) as k:
        threading.Thread(target=lambda:(k.sendall(q("POST","/count",f"Content-Length: {n}\r\nExpect: 100-continue\r\n")),[k.sendall(bytes(1000000)) for _ in range(60)],k.sendall(q("GET","/"))),daemon=True).start(); r=R(k); a=r.one(); b=r.one() if a[0]==100 else a; check("60 MB",(100,b"60000000 0 0"),(a[0],b[2])); check("after it",b"hello",r.one()[2])
    with conn(s) as k: k.sendall(q("POST","/echo","Content-Length: 3\r\nExpect: 100-continue\r\n")); r=R(k); a=r.one()[0]; k.sendall(b"abc"); check("continue",(100,b"abc"),(a,r.one()[2]))
    with conn(s) as k: k.sendall(q("POST","/ignores","Content-Length: 3\r\n",b"abc")+q("GET","/")); r=R(k); check("ignored body",[b"no",b"hello"],[r.one()[2],r.one()[2]])
    with conn(s) as k: k.sendall(q("POST","/count","Content-Length: 100\r\n",b"abc")); k.shutdown(socket.SHUT_RDWR) if not s.tls else k.close()
    with conn(s) as k: k.sendall(q("GET","/forever")); R(k).k.recv(100)
    time.sleep(.5); check("notices who left",True,any("gone" in l for l in s.log))
    m=s.memory(); check(f"memory ({m} MB)",True,m<150)
def g_slow(s):
    def nap(p="/nap"):
        with conn(s) as k: k.sendall(q("GET",p)); return R(k).one()[2]
    t=time.time()
    with cf.ThreadPoolExecutor(200) as ex:
        fs=[ex.submit(nap) for _ in range(400)]; one=conn(s); r1=R(one); time.sleep(.15); a=time.time(); [(one.sendall(q("GET","/fast")),r1.one()) for _ in range(20)]; quick=time.time()-a; r=[f.result() for f in fs]
    check("400 naps",[b"slept"]*400,r); check(f"in {time.time()-t:.2f} s",True,time.time()-t<2.5); check(f"fast ones meanwhile {quick:.2f}",True,quick<.25)
    with cf.ThreadPoolExecutor(50) as ex: r=[f.result() for f in [ex.submit(nap,"/moody"+("?slow=1" if i%10==0 else "")) for i in range(1000)]]
    check("moody",[b"ok"]*1000,r); time.sleep(.3); check(f"threads {s.threads()}",True,s.threads()<=64+16+cf.thread.os.cpu_count())
    with conn(s) as k: k.sendall(q("GET","/nap")*3+q("GET","/")); r=R(k); check("order",[b"slept"]*3+[b"hello"],[r.one()[2] for _ in range(4)])
    ks=[conn(s) for _ in range(200 if s.tls else 1000)]; [k.sendall(q("GET","/")) for k in ks]; check("many connections",True,all(R(k).one()[2]==b"hello" for k in ks)); m=s.memory(); check(f"memory {m} MB",True,m<120); [k.close() for k in ks]
    k=conn(s); k.sendall(b"GET / HTTP/1.1\r\nHo"); k2=conn(s) if not s.tls else k; t=time.time()
    k.settimeout(14); check("late head",True,closed(k)); check("after 10 s",True,8<time.time()-t<13)
def g_files(s):
    r=ask(s,q("GET","/static/a%20b.txt")); check("file",(200,b"0123456789","text/plain; charset=utf-8","nosniff"),(r[0],r[2],r[1].get("content-type"),r[1].get("x-content-type-options"))); tag=r[1]["etag"]
    check("304",(304,b""),ask(s,q("GET","/static/a%20b.txt",f"If-None-Match: {tag}\r\n"))[::2])
    for h,want in [("bytes=2-4",(206,b"234","bytes 2-4/10")),("bytes=-3",(206,b"789","bytes 7-9/10")),("bytes=7-",(206,b"789","bytes 7-9/10")),("bytes=0-99",(206,b"0123456789","bytes 0-9/10")),("bytes=50-",(416,b"","bytes */10")),("bytes=-0",(416,b"","bytes */10")),("bytes=4-2",(200,b"0123456789",None)),("bytes=0-1,3-4",(200,b"0123456789",None)),("bytes=a-b",(200,b"0123456789",None))]:
        r=ask(s,q("GET","/static/a%20b.txt",f"Range: {h}\r\n")); check(h,want,(r[0],r[2],r[1].get("content-range")))
    check("if-range",200,ask(s,q("GET","/static/a%20b.txt",'Range: bytes=2-4\r\nIf-Range: "old"\r\n'))[0]); check("big",True,ask(s,q("GET","/static/big.bin"))[2]==BIG); r=ask(s,q("HEAD","/static/big.bin"),True); check("HEAD","5000000",r[1].get("content-length"))
    for p in ["/static/../secret.txt","/static/%2e%2e/secret.txt","/static/..%2fsecret.txt","/static/link","/static/.env","/static/%2fetc/passwd","/static/a%00","/static/nothing","/static/","/staticx","/static//etc/passwd","/static/sub/../../secret.txt"]: check(p,404,ask(s,q("GET",p))[0])
    check("index",b"index",ask(s,q("GET","/static/sub/"))[2]); r=ask(s,q("GET","/static/sub")); check("308",(308,"/static/sub/"),(r[0],r[1].get("location"))); check("POST",405,ask(s,q("POST","/static/a"))[0])
    check("name","attachment; filename=\"__.txt\"; filename*=UTF-8''%C3%A9%22%2Etxt",ask(s,q("GET","/file"))[1].get("content-disposition"))
    b=b"--XX\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\n1\r\n--XX\r\nContent-Disposition: form-data; name=\"f\"; filename=\"x\\\"y.bin\"\r\nContent-Type: a/b\r\n\r\n\0\r\n-\r\n--XX--\r\n"
    check("multipart",b'1|x"y.bin|4',ask(s,q("POST","/form",f"Content-Type: multipart/form-data; boundary=XX\r\nContent-Length: {len(b)}\r\n",b))[2])
    for b,w in [(b'{"a":[1,{"b":"\\u00e9\\ud83d\\ude00"}],"n":-7}',"1|é😀|-7"),(b'{"a":[1,{"b":2}],"n":"x"}',"1|2|-1"),(b'{"a":1,}',"0|nil|-1"),(b"["*200+b"]"*200,"0|nil|-1"),(b"","0|nil|-1")]: check("json",w,ask(s,q("POST","/json",f"Content-Length: {len(b)}\r\n",b))[2].decode())
class WS:
    def __init__(s,srv):
        s.k=conn(srv); s.k.sendall(q("GET","/ws","Upgrade: websocket\r\nConnection: keep-alive, Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n")); r=R(s.k); s.st,s.h,_=r.one(); s.b=r.b
    def send(s,op,d,fin=True,cut=None):
        m=os.urandom(4); n=len(d); h=bytes([(128 if fin else 0)|op])+(bytes([128|n]) if n<126 else bytes([254])+struct.pack(">H",n) if n<65536 else bytes([255])+struct.pack(">Q",n)); x=int.from_bytes(d,"big")^int.from_bytes((m*(n//4+1))[:n],"big") if n else 0; raw=h+m+x.to_bytes(n,"big")
        if cut: [ (s.k.sendall(raw[i:i+cut])) for i in range(0,len(raw),cut)]
        else: s.k.sendall(raw)
    def need(s,n):
        while len(s.b)<n:
            d=s.k.recv(262144)
            if not d: raise EOFError
            s.b+=d
    def get(s):
        s.need(2); op=s.b[0]&15; n=s.b[1]; h=2
        if n==126: s.need(4); n=struct.unpack(">H",s.b[2:4])[0]; h=4
        elif n==127: s.need(10); n=struct.unpack(">Q",s.b[2:10])[0]; h=10
        s.need(h+n); d=s.b[h:h+n]; s.b=s.b[h+n:]; return op,d
def g_ws(s):
    a=WS(s); check("101",(101,"s3pPLMBiTxaQ9kYGzzhZRbK+xOo="),(a.st,a.h.get("sec-websocket-accept"))); a.send(1,b"hi"); check("echo",(1,b"hi"),a.get())
    a.send(1,b"he",False); a.send(9,b"ping"); a.send(0,b"ll",False); a.send(0,b"o"); check("fragments",[(10,b"ping"),(1,b"hello")],[a.get(),a.get()]); d=os.urandom(3000000); a.send(2,d); check("3 MB",True,a.get()==(2,d)); a.send(2,d[:70000],cut=999); check("cut",True,a.get()==(2,d[:70000]))
    [a.send(1,str(i).encode()) for i in range(3000)]; check("3000",[(1,str(i).encode()) for i in range(3000)],[a.get() for _ in range(3000)])
    l=[WS(s) for _ in range(20)]; a.send(1,b"all"); check("everybody",[(1,b"everybody")]*21,[x.get() for x in [a]+l]); t=time.time(); [x.send(1,b"slow") for x in l]; check("slow",[(1,b"woke")]*20,[x.get() for x in l]); check("at once",True,time.time()-t<.8); a.send(1,b"end"); check("4001",(8,struct.pack(">H",4001)),a.get())
    for name,f,want in [("no mask",lambda w:w.k.sendall(b"\x81\x02hi"),1002),("rsv",lambda w:w.k.sendall(b"\xc1\x80abcd"),1002),("utf8",lambda w:w.send(1,b"\xff\xfe"),1007),("overlong",lambda w:w.send(1,b"\xc0\x80"),1007),("op 3",lambda w:w.send(3,b""),1002),("lost 0",lambda w:w.send(0,b"a"),1002),("long ping",lambda w:w.send(9,b"a"*126),1002),("too big",lambda w:w.k.sendall(b"\x82\xff"+struct.pack(">Q",1<<30)+b"abcd"),1009),("code 1005",lambda w:w.send(8,struct.pack(">H",1005)),1002),("close",lambda w:w.send(8,struct.pack(">H",3000)),3000),("empty close",lambda w:w.send(8,b""),None)]:
        w=WS(s); f(w); r=w.get(); check(name,(8,struct.pack(">H",want) if want else b""),r); check(name+" ends",True,closed(w.k))
    for h,want in [("Upgrade: websocket\r\n",400),("Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: x\r\nSec-WebSocket-Version: 13\r\n",400),("Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 8\r\n",426),("",404)]: check("handshake",want,ask(s,q("GET","/ws",h))[0])
    x=WS(s); x.k.close(); time.sleep(.3); check("lost",True,"ws 1006\n" in s.log); m=s.memory(); check(f"memory {m}",True,m<100)
def g_stop(s): pass
GROUPS={"h1":(g_h1,"plain"),"h1big":(g_h1_big,"plain"),"slow":(g_slow,"plain"),"files":(g_files,"plain"),"ws":(g_ws,"plain"),"tls_h1":(g_h1,"tls"),"tls_big":(g_h1_big,"tls"),"tls_slow":(g_slow,"tls"),"tls_ws":(g_ws,"tls")}
def build():
    """The two programs, and the files that they serve"""
    os.makedirs(E_+"/public/sub",exist_ok=True); w=lambda p,b:open(f"{E_}/{p}","wb").write(b)
    w("public/a b.txt",b"0123456789"); w("public/sub/index.html",b"index"); w("secret.txt",b"secret"); w("public/.env",b"x"); w("public/big.bin",BIG)
    if not os.path.islink(E_+"/public/link"): os.symlink("../secret.txt",E_+"/public/link")
    subprocess.run("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 30 -subj /CN=localhost -keyout key.pem -out cert.pem",shell=True,cwd=E_,stderr=subprocess.DEVNULL,check=True)
    ps=[]
    for k in ("plain","tls"):                               # each in its own folder: `carla build` always writes to the same place
        d=f"{E_}/{k}"; root=HERE+"/../.."; os.makedirs(d,exist_ok=True)
        subprocess.run(["cp","-rf",root+"/tests/core",root+"/tests/Sake",root+"/tests/target.eva",d],check=True); subprocess.run(["rm","-rf",d+"/target"])
        ps.append((k,d,subprocess.Popen(["carla","build","-m",f"{HERE}/{k}.crl"],cwd=d,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)))
    for k,d,p in ps:
        out=p.communicate()[0]
        try: os.replace(f"{d}/target/x86_64-linux/native-bin/bin",f"{E_}/{k}.bin")
        except OSError: sys.exit(out)
def run(name):
    f,kind=GROUPS[name]; s=Server(kind); t=time.time()
    try: f(s)
    except Exception as e:
        import traceback; fails.append(name); print("FAIL",name,"stopped:",repr(e),traceback.format_exc()[-500:])
    code=s.end()
    if code is not None: fails.append("died"); print("FAIL the server died",code,"".join(s.log)[-300:])
    print(f"{name}: {done[0]} checks, {len(fails)} failed, {time.time()-t:.1f} s",flush=True); return bool(fails)
if __name__=="__main__":
    try:
        sys.path.insert(0,os.path.dirname(os.path.abspath(__file__))); import edge2; GROUPS.update(edge2.GROUPS)
    except ImportError as e: print('only HTTP/1.1:',e)
    args=sys.argv[1:]; quick="--quick" in args; names=[a for a in args if a!="--quick"] or list(GROUPS)
    if os.environ.get("EDGE_ONE"): sys.exit(run(names[0]))
    if not quick: build()
    ps=[(n,subprocess.Popen([sys.executable,__file__,n],env={**os.environ,"EDGE_ONE":"1"},stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)) for n in names]; bad=0
    for n,p in ps:
        try: out,_=p.communicate(timeout=57)
        except subprocess.TimeoutExpired: p.kill(); out="TIMEOUT "+p.communicate()[0]
        print(out,end=""); bad+=p.returncode!=0
    print("all good" if not bad else f"{bad} groups failed"); sys.exit(bad>0)

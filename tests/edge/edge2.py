"""The groups of HTTP/2 and HTTP/3 of edge.py"""
import sys,os,glob,ssl,socket,struct,time,random,asyncio,hashlib,threading
sys.path[1:1]=glob.glob(os.path.dirname(os.path.abspath(__file__))+"/../../bench/build/python/lib/python3*/site-packages")
import __main__ as M
check=lambda *a:M.check(*a)
BIG=bytes(i%251 for i in range(5000000))
import h2.connection,h2.config,h2.events as ev,h2.settings
class H2:
    def __init__(s,srv,window=None,frame=None,table=None):
        s.k=M.conn(srv,"h2"); s.c=h2.connection.H2Connection(h2.config.H2Configuration(client_side=True,header_encoding="utf-8",validate_outbound_headers=False,normalize_outbound_headers=False)); st={}
        if window is not None: st[4]=window
        if frame: st[5]=frame
        if table is not None: st[1]=table
        s.c.local_settings=h2.settings.Settings(client=True,initial_values={**dict(s.c.local_settings),**st}); s.c.max_inbound_frame_size=frame or 16384; s.c.initiate_connection(); s.r={}; s.ends=set(); s.resets={}; s.gone=None; s.auto=True; s.flush()
    def flush(s):
        d=s.c.data_to_send()
        if d: s.k.sendall(d)
    def start(s,m,p,h=(),end=True,**kw):
        i=s.c.get_next_available_stream_id(); s.r[i]=[{},bytearray()]; s.c.send_headers(i,[(":method",m),(":path",p),(":scheme","https"),(":authority","x"),*h],end_stream=end); s.flush(); return i
    def pump(s,t=5):
        s.k.settimeout(t); d=s.k.recv(262144)
        if not d: raise EOFError
        for e in s.c.receive_data(d):
            i=getattr(e,"stream_id",None)
            if isinstance(e,ev.ResponseReceived) and i in s.r: s.r[i][0]=dict(e.headers)
            elif isinstance(e,ev.DataReceived):
                if i in s.r: s.r[i][1]+=e.data
                if s.auto and e.flow_controlled_length: s.c.acknowledge_received_data(e.flow_controlled_length,i)
            elif isinstance(e,ev.StreamEnded): s.ends.add(i)
            elif isinstance(e,ev.StreamReset): s.resets[i]=e.error_code; s.ends.add(i)
            elif isinstance(e,ev.ConnectionTerminated): s.gone=e.error_code
        s.flush()
    def wait(s,*ids):
        while not set(ids)<=s.ends: s.pump()
        return [(int(s.r[i][0].get(":status",0)),bytes(s.r[i][1])) for i in ids]
    def body(s,i,b,end=True):
        j=0
        while j<len(b):
            n=min(s.c.local_flow_control_window(i),s.c.max_outbound_frame_size,len(b)-j)
            if n<=0: s.pump(); continue
            s.c.send_data(i,b[j:j+n]); j+=n; s.flush()
        if end: s.c.end_stream(i); s.flush()
def g_h2(srv):
    c=H2(srv); check("hello",[(200,b"hello")],c.wait(c.start("GET","/"))); check("seen",[(200,b"GET|/seen/a%20b|q=c+d|a b|c d|Z")],c.wait(c.start("GET","/seen/a%20b?q=c+d",[("x-a","Z")]))); i=c.start("HEAD","/big?n=1000"); check("HEAD",[(200,b"")],c.wait(i)); check("length","1000",c.r[i][0].get("content-length"))
    ids=[c.start("GET",f"/seen/{k}") for k in range(200)]; check("200 at once",[(200,f"GET|/seen/{k}||{k}|nil|nil".encode()) for k in range(200)],c.wait(*ids)); t=time.time(); ids=[c.start("GET","/nap") for _ in range(100)]; q=c.start("GET","/"); c.wait(q); quick=time.time()-t; check("quick during naps",True,quick<.28); check("naps",[(200,b"slept")]*100,c.wait(*ids)); check("together",True,time.time()-t<.9)
    b=os.urandom(3000000); i=c.start("POST","/echo",end=False); c.body(i,b); check("echo 3 MB",True,c.wait(i)[0]==(200,b)); check("404 405",[404,405],[c.wait(c.start("GET","/no"))[0][0],c.wait(c.start("PATCH","/echo"))[0][0]])
    i=c.start("POST","/count",end=False); c.body(i,bytes(20000000)); check("20 MB",[(200,b"20000000 0 0")],c.wait(i)); i=c.start("POST","/echo",[("content-length","9000000")],end=False); check("too big",413,c.wait(i)[0][0]); i=c.start("POST","/ignores",end=False); check("ignored",[(200,b"no")],c.wait(i)); check("204",[(204,b"")],c.wait(c.start("GET","/204")))
    i=c.start("POST","/echo",[("content-length","5")],end=False); c.body(i,b"abc"); c.wait(i); check("less than it said",True,c.resets.get(i) is not None); w=bytes(i%251 for i in range(100000))*50; check("pieces",True,c.wait(c.start("GET","/pieces"))[0][1]==w); check("file",True,c.wait(c.start("GET","/static/big.bin"))[0][1]==BIG); check("range",[(206,b"234")],c.wait(c.start("GET","/static/a%20b.txt",[("range","bytes=2-4")])))
    for window,frame in ((0,None),(1,None),(1000,None),(100000,65536)):    # who gives little
        n=300 if window<2 else 5000000; d=H2(srv,window=window,frame=frame); d.auto=False; i=d.start("GET",f"/big?n={n}"); got=0; t=time.time()
        while i not in d.ends and time.time()-t<9:
            if window==0 or len(d.r[i][1])>=got:
                got=len(d.r[i][1])+1
                try: d.c.increment_flow_control_window(max(window,7) if window<2 else 500000,i); d.c.increment_flow_control_window(max(window,7) if window<2 else 500000); d.flush()
                except Exception: pass
            d.pump()
        check(f"window {window}",True,bytes(d.r[i][1])==BIG[:n])
    d=H2(srv,table=0); check("no table",[(200,b"hello")]*3,d.wait(*[d.start("GET","/",[("cookie","a=b"),("x-long","y"*5000)]) for _ in range(3)])); d=H2(srv)
    for k in range(200): d.start("GET","/seen/z",[(f"x-{k}","v"*(k*7%300)),("x-a",str(k))])
    check("the table turns",[(200,f"GET|/seen/z||z|nil|{k}".encode()) for k in range(200)],d.wait(*list(d.r))); check("big headers",431,d.wait(d.start("GET","/",[(f"x-{k}","v"*4000) for k in range(20)]))[0][0]); check("goes on",[(200,b"hello")],d.wait(d.start("GET","/")))
    for name,h in [("upper",[("X-A","b")]),("connection",[("connection","close")]),("te",[("te","gzip")]),("line",[("x","a\r\nb")]),("late :path",[("x","a"),(":path","/")]),("two :path",[(":path","/")]),("unknown :x",[(":x","a")]),("empty name",[("","a")])]: i=d.start("GET","/",h); d.wait(i); check(name,1,d.resets.get(i))
    i=d.start("GET","/nap"); d.c.reset_stream(i,8); d.flush(); i=d.start("GET","/forever"); [d.pump() for _ in range(3)]; d.c.reset_stream(i,8); d.flush(); check("after resets",[(200,b"hello")],d.wait(d.start("GET","/"))); time.sleep(.5); check("notices",True,any("gone" in l for l in srv.log))
    ids=[d.start("GET","/moody?slow=1") if k%7==0 else d.start("GET","/moody") for k in range(150)]; check("moody",[(200,b"ok")]*150,d.wait(*ids))
    d=H2(srv); d.start("GET","/nap"); d.start("GET","/forever"); d.k.close(); time.sleep(.5); check("alive",[(200,b"hello")],c.wait(c.start("GET","/")))
def fr(kind,flags,i,b=b"",n=None): return struct.pack(">I",len(b) if n is None else n)[1:]+bytes([kind,flags])+struct.pack(">I",i)+b
def g_h2_bad(srv):
    PRE=b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"; REQ=bytes([0x82,0x87,0x84,0x41,1])+b"x"
    def go(raw,t=2):
        k=M.conn(srv,"h2"); out=b""; code=None
        try:
            k.sendall(raw); k.settimeout(t)
            while True:
                d=k.recv(65536)
                if not d: break
                out+=d; j=0
                while j+9<=len(out):
                    n=int.from_bytes(out[j:j+3],"big")
                    if j+9+n>len(out): break
                    if out[j+3]==7: code=int.from_bytes(out[j+13:j+17],"big")
                    j+=9+n
        except (TimeoutError,ConnectionError,ssl.SSLError): pass
        k.close(); return code
    for name,raw,want in [("bad start",b"PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n"+fr(4,0,0),None),("long frame",PRE+fr(4,0,0)+fr(0,0,1,b"",20000)+bytes(20000),6),("data in 0",PRE+fr(4,0,0)+fr(0,0,0,b"a"),1),("data before",PRE+fr(4,0,0)+fr(0,0,1,b"a"),1),("even stream",PRE+fr(4,0,0)+fr(1,5,2,REQ),1),("in the middle",PRE+fr(4,0,0)+fr(1,1,1,REQ)+fr(6,0,0,bytes(8)),1),("alone 9",PRE+fr(4,0,0)+fr(9,4,1,REQ),1),("bad index",PRE+fr(4,0,0)+fr(1,5,1,b"\xfe"),9),("index 0",PRE+fr(4,0,0)+fr(1,5,1,b"\x80"),9),("bad huffman",PRE+fr(4,0,0)+fr(1,5,1,b"\x82\x87\x44\x84\xff\xff\xff\xff"),9),("cut text",PRE+fr(4,0,0)+fr(1,5,1,b"\x82\x87\x44\x20ab"),9),("huge number",PRE+fr(4,0,0)+fr(1,5,1,b"\xff"+b"\xff"*9),9),("settings 5",PRE+fr(4,0,0,b"12345"),6),("settings ack",PRE+fr(4,1,0,b"123456"),6),("window 0",PRE+fr(4,0,0)+fr(8,0,0,bytes(4)),1),("window over",PRE+fr(4,0,0)+fr(8,0,0,b"\x7f\xff\xff\xff"),3),("first window",PRE+fr(4,0,0,b"\0\4\xff\xff\xff\xff"),3),("push",PRE+fr(4,0,0)+fr(5,4,1,bytes(4)),1),("ping 7",PRE+fr(4,0,0)+fr(6,0,0,bytes(7)),6),("pads",PRE+fr(4,0,0)+fr(1,13,1,b"\xff"+REQ),1),("no end",PRE+fr(4,0,0)+fr(1,1,1,REQ)+b"".join(fr(9,0,1,bytes(16000)) for _ in range(10)),11),("resets",PRE+fr(4,0,0)+b"".join(fr(1,5,2*k+1,REQ)+fr(3,0,2*k+1,b"\0\0\0\x08") for k in range(3000)),11),("table size",PRE+fr(4,0,0)+fr(1,5,1,b"\x3f\xe1\xff\x03"+REQ),9)]: check(name,want,go(raw))
    rnd=random.Random(5); good=PRE+fr(4,0,0)+b"".join(fr(1,5,2*k+1,REQ) for k in range(5))+fr(1,4,11,b"\x83\x87\x44\x05/echo\x41\x01x")+fr(0,1,11,b"hello")
    for t in range(150):                                    # junk after a good start
        b=bytearray(good)
        for _ in range(rnd.randint(1,8)): b[rnd.randrange(24,len(b))]=rnd.randrange(256)
        if rnd.random()<.3: b=b[:rnd.randrange(24,len(b))]
        go(bytes(b),.05)
    for t in range(100): go(PRE+bytes(rnd.randrange(256) if rnd.random()<.5 else 0 for _ in range(rnd.randrange(400))),.03)
    c=H2(srv); check("alive",[(200,b"hello")],c.wait(c.start("GET","/")))
class Proxy(asyncio.DatagramProtocol):
    """Loses, repeats and changes the order of the packets"""
    def __init__(s,port,loss,seed): s.port=port; s.loss=loss; s.rnd=random.Random(seed); s.up={}; s.moved=False
    def connection_made(s,t): s.t=t
    def later(s,f,*a):
        if s.rnd.random()<s.loss: return
        for _ in range(2 if s.rnd.random()<s.loss/2 else 1): asyncio.get_running_loop().call_later(s.rnd.random()*.004 if s.rnd.random()<.3 else .001,f,*a)
    def datagram_received(s,d,a):
        key=(a,s.moved); u=s.up.get(key)
        if u is None:
            k=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); k.setblocking(False); k.connect(("127.0.0.1",s.port)); u=s.up[key]=k
            def back():
                try:
                    while True: x=k.recv(65536); s.later(s.t.sendto,x,a)
                except (BlockingIOError,ConnectionError): pass
            asyncio.get_running_loop().add_reader(k,back)
        def send():
            try: u.send(d)
            except OSError: pass
        s.later(send)
def g_h3(srv): import h3c; asyncio.run(asyncio.wait_for(h3_good(srv,h3c),50))
async def h3_good(srv,h3c):
    async with h3c.client(srv.port) as c:
        st=lambda r:(int(dict(r[0])[b":status"]),bytes(r[1]))
        check("hello",(200,b"hello"),st(await c.req("GET","/"))); check("seen",(200,b"GET|/seen/a%20b|q=c+d|a b|c d|Z"),st(await c.req("GET","/seen/a%20b?q=c+d",headers=[(b"x-a",b"Z")]))); check("many",[(200,f"GET|/seen/{k}||{k}|nil|nil".encode()) for k in range(1000)],[st(r) for r in sum([await asyncio.gather(*[c.req("GET",f"/seen/{k}") for k in range(j,j+100)]) for j in range(0,1000,100)],[])])
        t=time.time(); n=[c.req("GET","/nap") for _ in range(80)]; await c.req("GET","/"); check("quick",True,time.time()-t<.2); check("naps",[(200,b"slept")]*80,[st(r) for r in await asyncio.gather(*n)]); check("together",True,time.time()-t<.9)
        b=os.urandom(1500000); check("echo",True,st(await c.req("POST","/echo",b))==(200,b)); check("count",(200,b"3000000 0 0"),st(await c.req("POST","/count",bytes(3000000)))); check("big",True,st(await c.req("GET","/big"))==(200,BIG)); check("file",True,st(await c.req("GET","/static/big.bin"))==(200,BIG)); check("range",(206,b"234"),st(await c.req("GET","/static/a%20b.txt",headers=[(b"range",b"bytes=2-4")]))); check("204",(204,b""),st(await c.req("GET","/204"))); check("404 405",[404,405],[st(await c.req("GET","/no"))[0],st(await c.req("PATCH","/echo"))[0]]); check("too big",413,st(await c.req("POST","/echo",b"",headers=[(b"content-length",b"9000000")],end=False))[0])
        check("431",431,st(await c.req("GET","/",headers=[(b"x-%d"%k,b"v"*3000) for k in range(20)]))[0]) if False else None
        for name,h in [("upper",[(b"X-A",b"b")]),("connection",[(b"connection",b"close")]),("late",[(b"a",b"b"),(b":path",b"/")])]:
            try: await asyncio.wait_for(c.req("GET","/",headers=h),2); check(name,"reset","answer")
            except ConnectionResetError as e: check(name,"0x10e",str(e))
        f=c.req("GET","/forever"); await asyncio.sleep(.1); c._quic.stop_stream(c.last,0x10c); c.transmit(); await asyncio.sleep(.5); check("notices",True,any("gone" in l for l in srv.log)); f.cancel()
        c._quic.request_key_update(); check("new keys",[(200,b"hello")]*3,[st(await c.req("GET","/")) for _ in range(3)]); c._quic.request_key_update(); check("again",(200,b"hello"),st(await c.req("GET","/")))
        m=[c.req("GET","/moody?slow=1" if k%7==0 else "/moody") for k in range(150)]; check("moody",[(200,b"ok")]*150,[st(r) for r in await asyncio.gather(*m)])
    from aioquic.tls import CipherSuite
    async with h3c.client(srv.port,cipher_suites=[CipherSuite.AES_256_GCM_SHA384]) as c: check("AES 256",(200,b"hello"),st(await c.req("GET","/")))
    m=srv.memory(); check(f"memory {m}",True,m<150)
def g_h3_loss(srv): import h3c; asyncio.run(asyncio.wait_for(h3_loss(srv,h3c),54))
async def h3_loss(srv,h3c):
    st=lambda r:(int(dict(r[0])[b":status"]),bytes(r[1]))
    async def one(loss,seed,move):
        t,p=await asyncio.get_running_loop().create_datagram_endpoint(lambda:Proxy(srv.port,loss,seed),local_addr=("127.0.0.1",0)); port=t.get_extra_info("sockname")[1]; b=os.urandom(200000)
        try:
            async with h3c.client(port) as c:
                r=await asyncio.gather(*[c.req("GET",f"/seen/{k}") for k in range(60)]); check(f"loss {loss} #{seed}",[(200,f"GET|/seen/{k}||{k}|nil|nil".encode()) for k in range(60)],[st(x) for x in r])
                if move: p.moved=True
                check(f"echo {loss} #{seed}",True,st(await c.req("POST","/echo",b))==(200,b)); check(f"big {loss} #{seed}",True,st(await c.req("GET","/big?n=1000000"))==(200,BIG[:1000000]))
        except Exception as e: check(f"loss {loss} #{seed} move {move}","fine",repr(e))
        t.close()
    await asyncio.gather(*[one(l,s,m) for l,s,m in [(0,1,False),(0,2,True),(.02,3,False),(.02,4,True),(.05,5,False),(.1,6,False),(.1,7,True)]])
def g_h3_bad(srv):
    import h3c; rnd=random.Random(9); port=srv.port; k=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); k.connect(("127.0.0.1",port)); k.settimeout(1)
    d=b"\xc0"+b"\x1a\x2a\x3a\x4a"+b"\x08"+b"12345678"+b"\x03abc"+bytes(1200); k.send(d); r=k.recv(2000); check("versions",(b"\0\0\0\0",b"\x03abc",b"\0\0\0\1"),(r[1:5],r[5:9],r[-4:]))
    for _ in range(3000):
        n=rnd.choice([0,1,5,20,21,50,1200,1400]); b=bytearray(rnd.randbytes(n))
        if n>6 and rnd.random()<.7: b[0]=rnd.choice([0xc0,0xe0,0xd0,0xf0,0x40]); b[1:5]=b"\0\0\0\1"; b[5]=rnd.choice([0,8,20,21,255])
        try: k.send(bytes(b))
        except OSError: pass
    async def mangled():
        from aioquic.quic.connection import QuicConnection
        for t in range(12):                                 # what is wrong inside of the ciphers
            try:
                async with h3c.client(port) as c:
                    await asyncio.wait_for(c.req("GET","/"),2); i=c._quic.get_next_available_stream_id(); q=c._quic
                    if t<8: q.send_stream_data(i,rnd.randbytes(rnd.randint(1,900)),rnd.random()<.5)
                    elif t==8: q.send_stream_data(i,b"\0\5hello",True)
                    elif t==9: q.send_stream_data(i,b"\1\4\0\0\xff\xff",True)
                    elif t==10: q.send_stream_data(i,b"\1\3\2\0\xc1",True)
                    else: q.send_stream_data(i,b"\1\4\0\0\xd1\xd7\0\x44\0",True)
                    c.transmit(); await asyncio.sleep(.1)
            except Exception: pass
        async with h3c.client(port) as c: r=await asyncio.wait_for(c.req("GET","/"),3); check("alive",b"hello",bytes(r[1]))
    asyncio.run(mangled())
def g_h3_ws(srv): import h3c; asyncio.run(asyncio.wait_for(h3_ws(srv,h3c),20))
async def h3_ws(srv,h3c):
    from aioquic.h3.events import HeadersReceived
    async with h3c.client(srv.port) as c:
        def frame(op,d): return bytes([128|op,128|len(d)])+b"\1\2\3\4"+bytes(x^b"\1\2\3\4"[i%4] for i,x in enumerate(d))
        async def open_():
            i=c._quic.get_next_available_stream_id(); c.r[i]=[[],bytearray()]; c.w[i]=asyncio.get_running_loop().create_future()
            c.h.send_headers(i,[(b":method",b"CONNECT"),(b":protocol",b"websocket"),(b":scheme",b"https"),(b":authority",b"x"),(b":path",b"/ws"),(b"sec-websocket-version",b"13")]); c.transmit()
            while not c.r[i][0]: await asyncio.sleep(.005)
            return i
        async def got(i,n):
            for _ in range(400):
                if len(c.r[i][1])>=n: break
                await asyncio.sleep(.005)
            return bytes(c.r[i][1])
        a,b=await open_(),await open_(); check("open",(b":status",b"200"),c.r[a][0][0]); c.h.send_data(a,frame(1,b"hi")[:3],False); c.transmit(); await asyncio.sleep(.02); c.h.send_data(a,frame(1,b"hi")[3:],False); c.transmit(); check("echo",b"\x81\x02hi",await got(a,4)); c.r[a][1].clear(); c.h.send_data(b,frame(1,b"all"),False); c.transmit(); check("all",[b"\x81\x09everybody"]*2,[await got(a,11),await got(b,11)]); c.r[a][1].clear(); c.h.send_data(a,frame(1,b"end"),False); c.transmit(); check("end",b"\x88\x02"+struct.pack(">H",4001),await got(a,4)); c._quic.reset_stream(b,0x10c); c.transmit(); await asyncio.sleep(.3); check("codes",["ws 1006\n"],[l for l in srv.log if l.startswith("ws 1006")])
GROUPS={"h2":(g_h2,"tls"),"h2c":(g_h2,"plain"),"h2bad":(g_h2_bad,"plain"),"h3":(g_h3,"tls"),"h3loss":(g_h3_loss,"tls"),"h3bad":(g_h3_bad,"tls"),"h3ws":(g_h3_ws,"tls")}

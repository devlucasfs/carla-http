"""A client of HTTP/3 over aioquic, that lets the tests do what isn't right"""
import asyncio,ssl,sys
from aioquic.asyncio import connect, QuicConnectionProtocol
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived, DataReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ConnectionTerminated, StreamReset
class C(QuicConnectionProtocol):
    def __init__(s,*a,**k):
        super().__init__(*a,**k); s.h=H3Connection(s._quic); s.w={}; s.r={}; s.end=None
    def quic_event_received(s,e):
        if isinstance(e,ConnectionTerminated):
            s.end=(hex(e.error_code),e.frame_type,e.reason_phrase)
            for f in s.w.values():
                if not f.done(): f.set_exception(ConnectionError(s.end))
            s.w={}
        if isinstance(e,StreamReset) and e.stream_id in s.w: s.w.pop(e.stream_id).set_exception(ConnectionResetError(hex(e.error_code)))
        for x in s.h.handle_event(e):
            i=getattr(x,'stream_id',None)
            if i not in s.r: continue
            if isinstance(x,HeadersReceived): s.r[i][0].extend(x.headers)
            if isinstance(x,DataReceived): s.r[i][1]+=x.data
            if getattr(x,'stream_ended',False) and i in s.w: s.w.pop(i).set_result(s.r[i])
    def req(s,method,path,body=b"",headers=(),end=True):
        i=s._quic.get_next_available_stream_id(); s.r[i]=[[],bytearray()]; f=s.w[i]=asyncio.get_running_loop().create_future()
        s.h.send_headers(i,[(b":method",method.encode()),(b":scheme",b"https"),(b":authority",b"localhost"),(b":path",path.encode()),*headers],end_stream=end and not body)
        if body: s.h.send_data(i,body,end)
        s.transmit(); s.last=i; return f
def conf(**k):
    c=QuicConfiguration(is_client=True,alpn_protocols=["h3"],**k); c.verify_mode=ssl.CERT_NONE; return c
def client(port,**k): return connect("127.0.0.1",port,configuration=conf(**k),create_protocol=C)

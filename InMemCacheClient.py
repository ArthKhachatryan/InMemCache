import socket
from io import BytesIO
from collections import namedtuple

CRLF = b"\r\n"
Error = namedtuple("Error", ["message"])


class ProtocolHandler:
    def write(self, fh, data):
        buf = BytesIO()
        self._encode(buf, data)
        fh.write(buf.getvalue())
        fh.flush()

    def _encode(self, buf, obj):
        if isinstance(obj, str):
            obj = obj.encode()

        if isinstance(obj, bytes):
            buf.write(b"$%d\r\n%s\r\n" % (len(obj), obj))
        elif isinstance(obj, int):
            buf.write(b":%d\r\n" % obj)
        elif isinstance(obj, list):
            buf.write(b"*%d\r\n" % len(obj))
            for x in obj:
                self._encode(buf, x)

    def read(self, fh):
        lead = fh.read(1)
        if lead == b"+":
            return fh.readline().strip()
        if lead == b"$":
            n = int(fh.readline())
            if n < 0:
                return None
            data = fh.read(n + 2)
            return data[:-2]
        if lead == b":":
            return int(fh.readline())


class Client:
    def __init__(self, host="127.0.0.1", port=31337):
        self.proto = ProtocolHandler()
        self.sock = socket.create_connection((host, port))
        self.fh = self.sock.makefile("rwb")

    def _exec(self, *args):
        self.proto.write(self.fh, list(args))
        return self.proto.read(self.fh)

    def ping(self):       return self._exec("PING")
    def get(self, k):     return self._exec("GET", k)
    def set(self, k, v):  return self._exec("SET", k, v)
    def delete(self, k):  return self._exec("DEL", k)

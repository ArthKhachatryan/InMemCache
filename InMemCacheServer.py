from gevent import monkey, sleep, spawn
from gevent.server import StreamServer
from gevent.pool import Pool

import logging
from io import BytesIO
from collections import namedtuple

monkey.patch_all()

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("InMemCache")

CRLF = b"\r\n"
Error = namedtuple("Error", ["message"])


class CommandError(Exception):
    pass


class Disconnect(Exception):
    pass


class ProtocolHandler:
    def __init__(self):
        self.readers = {
            b"+": self._simple,
            b"-": self._error,
            b":": self._integer,
            b"$": self._bulk,
            b"*": self._array,
        }

    def read(self, fh):
        lead = fh.read(1)
        if not lead:
            raise Disconnect()
        fn = self.readers.get(lead)
        if not fn:
            raise CommandError("bad RESP frame")
        return fn(fh)

    def _line(self, fh):
        return fh.readline().rstrip(CRLF)

    def _simple(self, fh):
        return self._line(fh)

    def _error(self, fh):
        return Error(self._line(fh).decode())

    def _integer(self, fh):
        return int(self._line(fh))

    def _bulk(self, fh):
        n = int(self._line(fh))
        if n < 0:
            return None
        data = fh.read(n + 2)
        return data[:-2]

    def _array(self, fh):
        count = int(self._line(fh))
        return [self.read(fh) for _ in range(count)]

    def write(self, fh, obj):
        buf = BytesIO()
        self._encode(buf, obj)
        fh.write(buf.getvalue())
        fh.flush()

    def _encode(self, buf, obj):
        if isinstance(obj, str):
            obj = obj.encode()

        if isinstance(obj, bytes):
            buf.write(b"$%d\r\n%s\r\n" % (len(obj), obj))
        elif isinstance(obj, int):
            buf.write(b":%d\r\n" % obj)
        elif isinstance(obj, Error):
            buf.write(b"-%s\r\n" % obj.message.encode())
        elif obj is None:
            buf.write(b"$-1\r\n")
        elif isinstance(obj, (list, tuple)):
            buf.write(b"*%d\r\n" % len(obj))
            for x in obj:
                self._encode(buf, x)
        else:
            raise CommandError("cannot encode type")


class KeyValueStore:
    def __init__(self):
        self.data = {}
        self.expires = {}

    def get(self, k):
        return self.data.get(k)

    def set(self, k, v):
        self.data[k] = v
        return 1

    def delete(self, k):
        return 1 if self.data.pop(k, None) else 0


class Server:
    def __init__(self, host="127.0.0.1", port=31337):
        self.store = KeyValueStore()
        self.proto = ProtocolHandler()
        self.pool = Pool(128)
        self.server = StreamServer((host, port), self.handle, spawn=self.pool)

    def run(self):
        log.info("Server running on port 31337")
        self.server.serve_forever()

    def handle(self, conn, addr):
        fh = conn.makefile("rwb")
        while True:
            try:
                req = self.proto.read(fh)
                resp = self.dispatch(req)
            except Disconnect:
                return
            except Exception as e:
                resp = Error(str(e))
            self.proto.write(fh, resp)

    def dispatch(self, req):
        parts = req if isinstance(req, list) else req.split()
        cmd = parts[0].decode().upper()
        args = [p.decode() for p in parts[1:]]

        if cmd == "PING":
            return b"PONG"
        if cmd == "GET":
            return self.store.get(args[0])
        if cmd == "SET":
            return self.store.set(args[0], args[1])
        if cmd in ("DEL", "DELETE"):
            return self.store.delete(args[0])

        raise CommandError("unknown command")


if __name__ == "__main__":
    Server().run()

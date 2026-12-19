"""Network fault injection for the private demonstration cluster.

The PostgreSQL listeners relay the local, explicitly unencrypted test DSNs.
Only a transaction inserting a processing idempotency record can be paused.
The HTTP listeners relay real requests and record the selected TimeBook node.
"""
import http.client
import json
import re
import socket
import socketserver
import struct
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4


CONTROL = Path('/cluster/proxy')
UUID = re.compile(rb'[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}')
LOG_LOCK = threading.Lock()


def event(kind, **fields):
    with LOG_LOCK, (CONTROL / 'events.jsonl').open('a', encoding='utf-8') as file:
        file.write(json.dumps({'event': kind, **fields}) + '\n')


def marker(request_id, action):
    return CONTROL / f'{request_id}.{action}'


def hold(request_id, phase):
    path = marker(request_id, phase)
    if not path.exists():
        return
    event('hold', request_id=request_id, phase=phase)
    deadline = time.monotonic() + 70
    while path.exists():
        if marker(request_id, 'abort').exists() or time.monotonic() >= deadline:
            event('abort', request_id=request_id, phase=phase)
            raise ConnectionAbortedError('test connection interrupted')
        time.sleep(0.025)
    event('release', request_id=request_id, phase=phase)


def read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError
        data.extend(chunk)
    return bytes(data)


def frame(sock):
    tag = read_exact(sock, 1)
    header = read_exact(sock, 4)
    length = struct.unpack('!I', header)[0]
    if not 4 <= length <= 64 * 1024 * 1024:
        raise ValueError('invalid PostgreSQL message length')
    body = read_exact(sock, length - 4)
    return tag, body, tag + header + body


class DatabaseRelay(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with socket.create_connection((self.server.target, 5432), timeout=5) as upstream:
                upstream.settimeout(None)
                self.relay(upstream)
        except (OSError, EOFError, ValueError):
            pass

    def relay(self, upstream):
        client = self.request
        # StartupMessage is the only untyped message. Test DSNs explicitly use
        # sslmode=disable; authentication messages pass through untouched.
        header = read_exact(client, 4)
        length = struct.unpack('!I', header)[0]
        if not 8 <= length <= 65536:
            raise ValueError('invalid startup message')
        startup = read_exact(client, length - 4)
        if startup[:4] != b'\x00\x03\x00\x00':
            raise ValueError('expected local PostgreSQL protocol 3 startup')
        upstream.sendall(header + startup)
        state = {'request': None, 'reserve': False, 'commit': None}

        def close():
            for sock in (client, upstream):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        def receive():
            try:
                while True:
                    tag, body, raw = frame(upstream)
                    if tag == b'C' and body == b'COMMIT\x00' and state['commit']:
                        hold(state['commit'], 'after')
                        state['commit'] = None
                    client.sendall(raw)
            except (OSError, EOFError, ValueError):
                pass
            finally:
                close()

        reader = threading.Thread(target=receive, daemon=True)
        reader.start()
        try:
            while True:
                tag, body, raw = frame(client)
                query = b''
                if tag == b'P':
                    query = body.split(b'\x00', 2)[1]
                elif tag == b'Q':
                    query = body.rstrip(b'\x00')
                if tag == b'B':
                    for match in UUID.findall(body):
                        request_id = match.decode('ascii')
                        if any(marker(request_id, phase).exists() for phase in ('before', 'after', 'abort')):
                            state['request'] = request_id
                if b'INSERT INTO idempotency_keys' in query and b"'processing', 202" in query:
                    state['reserve'] = True
                if query.strip().upper() == b'COMMIT' and state['reserve'] and state['request']:
                    hold(state['request'], 'before')
                    state['commit'] = state['request']
                    state['reserve'] = False
                upstream.sendall(raw)
        except (OSError, EOFError, ValueError):
            pass
        finally:
            close()
            reader.join(2)


class TCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class HTTPRelay(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        request_id = None
        connection = uuid4().hex
        if self.command == 'POST' and self.path in ('/booking', '/api/bookings'):
            request_id = json.loads(body).get('request_id')
            event('http_request', node=self.server.target, request_id=request_id, connection=connection)
        conn = http.client.HTTPConnection(self.server.target, self.server.target_port, timeout=85)
        try:
            headers = {k: v for k, v in self.headers.items()
                       if k.lower() not in ('host', 'connection', 'content-length')}
            conn.request(self.command, self.path, body=body or None, headers=headers)
            response = conn.getresponse()
            data = response.read()
            if request_id:
                event('http_response', node=self.server.target, request_id=request_id,
                      status=response.status, body=json.loads(data), connection=connection)
                if (self.server.target == 'api_gateway' and isinstance(request_id, str)
                        and UUID.fullmatch(request_id.encode('utf-8'))):
                    drop = marker(request_id, 'drop-http')
                    if drop.exists():
                        drop.unlink()
                        event('http_drop', request_id=request_id, status=response.status,
                              body=json.loads(data))
                        # Keep the connection silent until the actual client times out.
                        time.sleep(8)
                        return
            self.send_response(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ('connection', 'transfer-encoding', 'content-length', 'server', 'date'):
                    self.send_header(key, value)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (OSError, http.client.HTTPException):
            # Connection failure is observed by the calling HTTP client.
            self.close_connection = True
        finally:
            conn.close()

    do_GET = do_POST = forward


def main():
    CONTROL.mkdir(exist_ok=True)
    servers = []
    for shard in range(1, 5):
        for offset, role in ((0, 'master'), (10, 'replica')):
            server = TCPServer(('0.0.0.0', 5400 + shard + offset), DatabaseRelay)
            server.target = f'shard_{shard}_{role}'
            servers.append(server)
    for listen, target, port in ((8001, 'timebook_1', 8001), (8002, 'timebook_2', 8001),
                                 (8003, 'api_gateway', 8000)):
        server = ThreadingHTTPServer(('0.0.0.0', listen), HTTPRelay)
        server.target, server.target_port = target, port
        servers.append(server)
    for server in servers:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Event().wait()


if __name__ == '__main__':
    main()


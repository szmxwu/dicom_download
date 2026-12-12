"""Enrollment-only TLS listener for H211 signed research scopes."""
import json
import os
import re
import ssl
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from direct_source_rpc import handle, load_context

SITES = {
    'dicoma800': ('172.21.0.27', Path('/tls'), Path('/code/a800-enrollment-client.pem')),
    'dicom136': ('172.17.250.136', Path('/etc/dicom136-research'),
                 Path('/etc/dicom136-research/h211-enrollment-client.pem')),
}
ISSUER_HOST = '192.0.0.211'
MAX_REQUEST = 256 * 1024


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, value):
        data = json.dumps(value).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        prefix = '/v1/dicom-download/releases'
        if self.server.release_upload and (self.path == prefix or self.path.startswith(prefix + '/')):
            from h136_release import handle_http
            handle_http(self, get=True)
        else:
            self.send_error(501)

    def do_POST(self):
        if self.server.release_upload and self.path == '/v1/dicom-download/releases':
            from h136_release import handle_http
            handle_http(self)
            return
        if self.path != '/v1/enrollment':
            self.reply(404, {'ok': False, 'error': 'DIRECT_ENROLLMENT_PATH'})
            return
        lengths = self.headers.get_all('Content-Length', [])
        if (self.headers.get('Transfer-Encoding') or len(lengths) != 1
                or not re.fullmatch(r'[0-9]{1,6}', lengths[0]) or not 0 < int(lengths[0]) <= MAX_REQUEST):
            self.reply(400, {'ok': False, 'error': 'DIRECT_ENROLLMENT_LIMIT'})
            return
        try:
            data = self.rfile.read(int(lengths[0]))
            if len(data) != int(lengths[0]):
                raise ValueError('DIRECT_ENROLLMENT_LENGTH')
            result = handle(self.server.config, json.loads(data), self.server.issuer)
        except (ValueError, TypeError, OSError, KeyError) as error:
            code = str(error)
            if not re.fullmatch(r'[A-Z0-9_]{1,80}', code):
                code = 'DIRECT_ENROLLMENT_REFUSED'
            self.reply(400, {'ok': False, 'error': code})
            return
        self.reply(200, result)


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, context, config, issuer):
        self.context = context
        self.config = config
        self.issuer = issuer
        self.release_upload = (config.get('site_source_id') == 'dicom136'
                               and Path('/etc/dicom136-research/release-issuer.pem').is_file())
        self.slots = threading.BoundedSemaphore(2)
        super().__init__(address, Handler)

    def verify_request(self, request, address):
        return address[0] == ISSUER_HOST

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            request.settimeout(12)
            with self.context.wrap_socket(request, server_side=True) as tls:
                self.finish_request(tls, address)
        except OSError:
            pass
        finally:
            self.shutdown_request(request)
            self.slots.release()

    def handle_error(self, request, address):
        pass


def main():
    if os.geteuid() != 0 or len(sys.argv) != 2:
        raise ValueError('DIRECT_ENROLLMENT_EXECUTION_SCOPE')
    config, issuer = load_context(Path(sys.argv[1]))
    site = SITES.get(config.get('site_source_id'))
    if site is None:
        raise ValueError('DIRECT_ENROLLMENT_SCOPE')
    host, tls_dir, client_ca = site
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_cert_chain(tls_dir / 'server.pem', tls_dir / 'server.key')
    context.load_verify_locations(cafile=str(client_ca))
    with Server((host, 8445), context, config, issuer) as server:
        server.serve_forever()


if __name__ == '__main__':
    main()

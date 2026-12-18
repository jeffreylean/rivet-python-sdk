"""Health and metrics routes next to the actors. Rivet opens no port for them, so the host
serves `/health` and `/metrics` itself, for a load balancer and for Prometheus.

Run it with `python examples/health.py`; README.md shows how to call it. The routes listen on
port 3000, or on the port in the `PORT` environment variable.
"""

import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from rivetkit import Actor, Registry, action


class Ping(Actor):
    @action
    def ping(self):
        return "pong"


registry = Registry()
registry.register("ping", Ping)


class Routes(BaseHTTPRequestHandler):
    routes = {"/health": registry.health, "/metrics": registry.prometheus_metrics}

    def do_GET(self):
        route = self.routes.get(self.path)
        if route is None:
            self.send_error(404)
            return
        response = route()
        self.send_response(response.status)
        for name, value in response.headers.items():
            self.send_header(name, value)
        self.send_header("content-length", str(len(response.body)))
        self.end_headers()
        self.wfile.write(response.body)


def serve_routes(address):
    """Serves the routes on `address`, a `(host, port)` pair, in a daemon thread."""
    server = ThreadingHTTPServer(address, Routes)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


if __name__ == "__main__":
    serve_routes(("", int(os.environ.get("PORT", "3000"))))
    registry.start()

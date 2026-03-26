#!/usr/bin/env python3
"""
Carbon Scorecard — Local Server with RadarBox API Proxy
========================================================
Serves the dashboard AND proxies RadarBox API calls to avoid CORS issues.

Usage:
    python serve.py              # Start on port 8080
    python serve.py --port 9000  # Start on custom port

Press Ctrl+C to stop.
"""
import http.server
import socketserver
import webbrowser
import os
import sys
import json
import urllib.request
import urllib.error

PORT = 8080
RADARBOX_URL = "https://api.radarbox.com/v2/flights/search"
RADARBOX_TOKEN = "e40e9d79b155af6f3fc39ad327b6dfad6f9ecd85"

# Track API usage to enforce credit limit
CREDIT_LIMIT = 100
api_calls_made = 0

# Change to the directory where this script lives
os.chdir(os.path.dirname(os.path.abspath(__file__)))


class DashboardHandler(http.server.SimpleHTTPRequestHandler):
    """Serves static files + proxies /api/radarbox requests."""

    def do_POST(self):
        global api_calls_made

        if self.path == "/api/radarbox":
            # Read the request body
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length) if content_length > 0 else b""

            # Check credit limit
            if api_calls_made >= CREDIT_LIMIT:
                self._json_response(429, {
                    "error": "Credit limit reached",
                    "message": f"Maximum {CREDIT_LIMIT} API calls allowed. {api_calls_made} used.",
                    "calls_made": api_calls_made,
                    "limit": CREDIT_LIMIT
                })
                return

            try:
                # Parse the request from the dashboard
                params = json.loads(body) if body else {}

                # Dashboard sends: { registration: "XX-YYY" } or { serialNumber: "1234" }
                registration = params.get("registration", "")
                serial_number = params.get("serialNumber", "")

                # Safety check: block bulk queries (no airline-wide searches)
                if not registration and not serial_number:
                    self._json_response(400, {
                        "error": "Missing required parameter",
                        "message": "Must specify registration or serialNumber. Bulk airline queries are not allowed to conserve credits."
                    })
                    return

                # Build the real RadarBox API payload (matches their v2 format)
                from datetime import datetime, timedelta
                now = datetime.utcnow()
                four_days_ago = now - timedelta(days=4)

                api_payload = {
                    "pageSize": 1,
                    "page": 1,
                    "toDate": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "fromDate": four_days_ago.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "aircraftClasses": ["AIRLINER"]
                }

                if serial_number:
                    api_payload["serialNumbers"] = [int(serial_number)] if serial_number.isdigit() else [serial_number]
                if registration:
                    api_payload["registrations"] = [registration]

                # Forward to RadarBox
                req_body = json.dumps(api_payload).encode("utf-8")
                req = urllib.request.Request(
                    RADARBOX_URL,
                    data=req_body,
                    headers={
                        "Authorization": f"Bearer {RADARBOX_TOKEN}",
                        "Content-Type": "application/json",
                        "Accept": "application/json"
                    },
                    method="POST"
                )

                api_calls_made += 1
                remaining = CREDIT_LIMIT - api_calls_made
                print(f"  [RadarBox] Call #{api_calls_made} | {remaining} credits remaining | Params: {params}")

                with urllib.request.urlopen(req, timeout=15) as resp:
                    data = resp.read()
                    result = json.loads(data)

                # RadarBox returns { flights: [...], ... }
                flights = result.get("flights", [])
                print(f"  [RadarBox] Got {len(flights)} flight(s)")

                # Wrap the response with credit info
                self._json_response(200, {
                    "flights": flights,
                    "credits": {
                        "used": api_calls_made,
                        "remaining": remaining,
                        "limit": CREDIT_LIMIT
                    }
                })

            except urllib.error.HTTPError as e:
                error_body = e.read().decode("utf-8", errors="replace")
                print(f"  [RadarBox] HTTP {e.code}: {error_body[:200]}")
                self._json_response(e.code, {
                    "error": f"RadarBox API returned HTTP {e.code}",
                    "detail": error_body[:500],
                    "credits": {"used": api_calls_made, "remaining": CREDIT_LIMIT - api_calls_made}
                })

            except urllib.error.URLError as e:
                print(f"  [RadarBox] Connection error: {e.reason}")
                self._json_response(502, {
                    "error": "Cannot reach RadarBox API",
                    "detail": str(e.reason),
                    "credits": {"used": api_calls_made, "remaining": CREDIT_LIMIT - api_calls_made}
                })

            except Exception as e:
                print(f"  [RadarBox] Error: {e}")
                self._json_response(500, {
                    "error": str(e),
                    "credits": {"used": api_calls_made, "remaining": CREDIT_LIMIT - api_calls_made}
                })

        elif self.path == "/api/credits":
            self._json_response(200, {
                "used": api_calls_made,
                "remaining": CREDIT_LIMIT - api_calls_made,
                "limit": CREDIT_LIMIT
            })
        else:
            self.send_error(404, "Not found")

    def do_GET(self):
        if self.path == "/api/credits":
            self._json_response(200, {
                "used": api_calls_made,
                "remaining": CREDIT_LIMIT - api_calls_made,
                "limit": CREDIT_LIMIT
            })
        else:
            # Serve static files normally
            super().do_GET()

    def _json_response(self, code, data):
        body = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        """Handle CORS preflight."""
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def log_message(self, format, *args):
        # Quieter logging — skip static file requests
        msg = format % args
        if "/api/" in msg:
            print(f"  {msg}")


# ── Main ──
if __name__ == "__main__":
    # Parse --port argument
    if "--port" in sys.argv:
        idx = sys.argv.index("--port")
        PORT = int(sys.argv[idx + 1])

    # Check required files
    missing = [f for f in ["index.html"] if not os.path.exists(f)]
    if missing:
        print(f"ERROR: Missing files: {', '.join(missing)}")
        sys.exit(1)

    try:
        httpd = socketserver.TCPServer(("", PORT), DashboardHandler)
    except OSError:
        httpd = socketserver.TCPServer(("", 0), DashboardHandler)
        PORT = httpd.server_address[1]

    url = f"http://localhost:{PORT}/index.html"
    print(f"Carbon Scorecard running at {url}")
    print(f"RadarBox API proxy at http://localhost:{PORT}/api/radarbox")
    print(f"Credit budget: {CREDIT_LIMIT} calls")
    print("Press Ctrl+C to stop.\n")

    webbrowser.open(url)

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print(f"\nServer stopped. RadarBox API calls used: {api_calls_made}/{CREDIT_LIMIT}")
        httpd.server_close()

# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Test Zerodha Kite Connect config validation, secret redaction, and factory registration.
"""

import json
import subprocess
import sys

import pytest

from nautilus_trader.adapters.kite import KITE
from nautilus_trader.adapters.kite import KITE_CLIENT_ID
from nautilus_trader.adapters.kite import KITE_VENUE
from nautilus_trader.adapters.kite import KiteDataClientConfig
from nautilus_trader.adapters.kite import KiteDataClientFactory
from nautilus_trader.adapters.kite import KiteExecutionClientConfig
from nautilus_trader.adapters.kite import KiteExecutionClientFactory
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import TraderId


EXPECTED_EXPORTS = [
    "KITE",
    "KITE_CLIENT_ID",
    "KITE_VENUE",
    "KiteDataClientConfig",
    "KiteDataClientFactory",
    "KiteExecutionClientConfig",
    "KiteExecutionClientFactory",
]


def _start_profile_server() -> tuple[subprocess.Popen[str], str]:
    payload = json.dumps(
        {
            "status": "success",
            "data": {
                "user_id": "AB1234",
                "user_name": "Test Trader",
                "user_shortname": "Test",
                "avatar_url": None,
                "user_type": "individual",
                "email": "test@example.com",
                "broker": "ZERODHA",
                "meta": {"demat_consent": "physical"},
                "products": ["CNC", "NRML", "MIS"],
                "order_types": ["MARKET", "LIMIT", "SL", "SL-M"],
                "exchanges": ["NSE", "BSE", "NFO", "BFO"],
            },
        },
    )
    # Run in a separate process so PyO3 holding the GIL during LiveNode.build() cannot starve it.
    server_script = (
        "from http.server import BaseHTTPRequestHandler, HTTPServer\n"
        f"payload = {payload!r}.encode()\n"
        "class H(BaseHTTPRequestHandler):\n"
        "    def do_GET(self):\n"
        "        if self.path == '/user/profile':\n"
        "            self.send_response(200)\n"
        "            self.send_header('Content-Type', 'application/json')\n"
        "            self.send_header('Content-Length', str(len(payload)))\n"
        "            self.end_headers()\n"
        "            self.wfile.write(payload)\n"
        "        else:\n"
        "            self.send_response(404)\n"
        "            self.end_headers()\n"
        "    def log_message(self, format, *args):\n"
        "        pass\n"
        "srv = HTTPServer(('127.0.0.1', 0), H)\n"
        "print(srv.server_address[1], flush=True)\n"
        "srv.serve_forever()\n"
    )

    proc = subprocess.Popen(
        [sys.executable, "-c", server_script],
        stdout=subprocess.PIPE,
        text=True,
    )

    assert proc.stdout is not None
    port = int(proc.stdout.readline().strip())
    return proc, f"http://127.0.0.1:{port}"


def test_exports_are_exact() -> None:
    """
    Test Kite public exports match the supported facade.
    """
    from nautilus_trader.adapters import kite

    assert list(kite.__all__) == EXPECTED_EXPORTS
    assert kite.KITE == KITE
    assert kite.KITE_CLIENT_ID == KITE_CLIENT_ID
    assert kite.KITE_VENUE == KITE_VENUE


def test_factories_expose_python_names() -> None:
    """
    Test Kite factories expose their registry names.
    """
    assert KiteDataClientFactory().name() == KITE
    assert KiteExecutionClientFactory().name() == KITE


def test_config_defaults_validation_and_redaction() -> None:
    """
    Test Kite configs validate strictly and redact secrets in repr/str.
    """
    canary = "s3cr3t-canary"

    data_cfg = KiteDataClientConfig(
        api_key=canary,
        access_token=canary,
        api_secret=canary,
        request_token=canary,
        base_url_http="http://127.0.0.1:8080",
        base_url_ws="ws://127.0.0.1:8081",
        timeout_secs=10,
    )

    assert data_cfg.exchanges == ["NSE", "BSE", "NFO", "BFO"]
    assert data_cfg.has_api_key is True
    assert data_cfg.has_access_token is True
    assert data_cfg.timeout_secs == 10
    assert canary not in repr(data_cfg)
    assert canary not in str(data_cfg)
    assert repr(data_cfg).count("<redacted>") == 4
    assert not hasattr(data_cfg, "api_key")
    assert not hasattr(data_cfg, "access_token")

    exec_cfg = KiteExecutionClientConfig(
        api_key=canary,
        access_token=canary,
        exchanges=["NSE", "NFO"],
        equity_product="MIS",
        derivative_product="NRML",
    )

    assert exec_cfg.exchanges == ["NSE", "NFO"]
    assert exec_cfg.equity_product == "MIS"
    assert exec_cfg.derivative_product == "NRML"
    assert canary not in repr(exec_cfg)
    assert canary not in str(exec_cfg)

    with pytest.raises(TypeError):
        KiteDataClientConfig(unknown_field=True)  # type: ignore[call-arg]

    with pytest.raises(TypeError):
        KiteExecutionClientConfig(proxy_url="http://127.0.0.1:8888")  # type: ignore[call-arg]

    with pytest.raises(ValueError, match="exchanges"):
        KiteDataClientConfig(exchanges=["MCX"])

    with pytest.raises(ValueError, match="equity_product"):
        KiteExecutionClientConfig(equity_product="BO")

    with pytest.raises(ValueError, match="base_url_http"):
        KiteDataClientConfig(base_url_http="http://127.0.0.1:8080/api")

    with pytest.raises(ValueError, match="base_url_ws"):
        KiteDataClientConfig(base_url_ws="ws://127.0.0.1:8081/?token=abc")


def test_live_node_builder_constructs_kite_clients() -> None:
    """
    Test a public Python LiveNode can construct both Kite clients without connecting.
    """
    server, base_url_http = _start_profile_server()
    try:
        trader_id = TraderId.from_str("TESTER-001")
        node = (
            LiveNode.builder("KITE-PYTEST-001", trader_id, Environment.SANDBOX)
            .add_data_client(
                None,
                KiteDataClientFactory(),
                KiteDataClientConfig(
                    api_key="dummy-key",
                    access_token="dummy-token",
                    base_url_http=base_url_http,
                ),
            )
            .add_exec_client(
                None,
                KiteExecutionClientFactory(),
                KiteExecutionClientConfig(
                    api_key="dummy-key",
                    access_token="dummy-token",
                    base_url_http=base_url_http,
                ),
            )
            .build()
        )

        assert node.trader_id == trader_id
        assert node.environment == Environment.SANDBOX
    finally:
        server.terminate()
        server.wait(timeout=5)


def test_live_node_rejects_mismatched_config_type() -> None:
    """
    Test factory downcast rejects a wrong config type cleanly.
    """
    trader_id = TraderId.from_str("TESTER-001")
    with pytest.raises(Exception, match="KiteDataClientConfig"):
        (
            LiveNode.builder("KITE-PYTEST-BAD", trader_id, Environment.SANDBOX)
            .add_data_client(
                None,
                KiteDataClientFactory(),
                KiteExecutionClientConfig(
                    api_key="dummy-key",
                    access_token="dummy-token",
                ),
            )
            .build()
        )

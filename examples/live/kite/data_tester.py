#!/usr/bin/env python3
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
Stream Zerodha Kite Connect market data with the built-in DataTester actor.

WARNING: Kite Connect has NO paper trading or testnet environment. This example
connects to the live Zerodha Kite API and subscribes to quotes and 5-level book
snapshots (Mode::Full). No orders are placed.

Credentials are read from environment variables when omitted from config:

- ``KITE_API_KEY``
- ``KITE_ACCESS_TOKEN`` (recommended when running both data and exec clients)
- or ``KITE_API_SECRET`` + ``KITE_REQUEST_TOKEN`` for a single-use startup exchange.
"""

from __future__ import annotations

from nautilus_trader.adapters.kite import KITE
from nautilus_trader.adapters.kite import KiteDataClientConfig
from nautilus_trader.adapters.kite import KiteDataClientFactory
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import BarType
from nautilus_trader.model import ClientId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TraderId
from nautilus_trader.testkit import DataTesterConfig


TRADER_ID = TraderId.from_str("TESTER-001")
INSTRUMENT_ID = InstrumentId.from_str("INFY.NSE")
BAR_TYPE = BarType.from_str(f"{INSTRUMENT_ID}-1-MINUTE-LAST-EXTERNAL")


def main() -> None:
    """
    Run the example.
    """
    node = (
        LiveNode.builder("KITE-DATA-TESTER-001", TRADER_ID, Environment.LIVE)
        .add_data_client(
            None,
            KiteDataClientFactory(),
            KiteDataClientConfig(
                exchanges=["NSE", "NFO"],
            ),
        )
        .build()
    )
    node.add_builtin_actor(
        "DataTester",
        DataTesterConfig(
            client_id=ClientId.from_str(KITE),
            instrument_ids=[INSTRUMENT_ID],
            bar_types=[BAR_TYPE],
            subscribe_quotes=True,
            subscribe_book_deltas=True,
            subscribe_trades=False,  # Unsupported on Kite WS snapshot feed
            request_bars=True,
            manage_book=True,
            log_data=True,
        ),
    )
    node.run()


if __name__ == "__main__":
    main()

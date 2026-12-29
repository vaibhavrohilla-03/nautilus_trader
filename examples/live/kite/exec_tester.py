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
Manual Zerodha Kite Connect execution harness using the built-in ExecTester strategy.

WARNING - REAL CAPITAL / NO TESTNET:
Kite Connect has NO paper trading or sandbox environment. With ``DRY_RUN = False``,
this script submits REAL orders on your live Zerodha account using real capital.
Note also:
- A static IP whitelist is required by Zerodha for order placement.
- Exchange price bands and circuit limits reject unrealistic limit prices.
- ``PostOnly``, order lists, and ``ReduceOnly`` are unsupported on Kite ``regular``.

Credentials are read from environment variables when omitted from config:

- ``KITE_API_KEY``
- ``KITE_ACCESS_TOKEN`` (use a pre-exchanged token because ``request_token`` is single-use)
"""

from __future__ import annotations

from nautilus_trader.adapters.kite import KITE
from nautilus_trader.adapters.kite import KiteDataClientConfig
from nautilus_trader.adapters.kite import KiteDataClientFactory
from nautilus_trader.adapters.kite import KiteExecutionClientConfig
from nautilus_trader.adapters.kite import KiteExecutionClientFactory
from nautilus_trader.common import Environment
from nautilus_trader.config import LiveExecutionEngineConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import ClientId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Quantity
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TraderId
from nautilus_trader.testkit import ExecTesterConfig


# Keep DRY_RUN = True unless manually testing live execution with real capital.
DRY_RUN = True
TRADER_ID = TraderId.from_str("TESTER-001")
STRATEGY_ID = StrategyId.from_str("EXEC_TESTER-001")
INSTRUMENT_ID = InstrumentId.from_str("INFY.NSE")
ORDER_QTY = "1"
TOB_OFFSET_TICKS = 5


def main() -> None:
    """
    Run the example.
    """
    node = (
        LiveNode.builder("KITE-EXEC-TESTER-001", TRADER_ID, Environment.LIVE)
        .with_reconciliation(reconciliation=True)
        .with_exec_engine_config(
            LiveExecutionEngineConfig(
                reconciliation_lookback_mins=180,
                reconciliation_instrument_ids=[str(INSTRUMENT_ID)],
                open_check_interval_secs=15,
                position_check_interval_secs=30,
            ),
        )
        .add_data_client(
            None,
            KiteDataClientFactory(),
            KiteDataClientConfig(
                exchanges=["NSE"],
            ),
        )
        .add_exec_client(
            None,
            KiteExecutionClientFactory(),
            KiteExecutionClientConfig(
                exchanges=["NSE"],
                equity_product="CNC",
                derivative_product="NRML",
            ),
        )
        .build()
    )
    node.add_builtin_strategy(
        "ExecTester",
        ExecTesterConfig(
            strategy_id=STRATEGY_ID,
            instrument_id=INSTRUMENT_ID,
            client_id=ClientId.from_str(KITE),
            external_order_instrument_ids=[INSTRUMENT_ID],
            order_qty=Quantity.from_str(ORDER_QTY),
            subscribe_quotes=True,
            subscribe_trades=False,
            enable_limit_buys=True,
            enable_limit_sells=False,
            enable_stop_buys=False,
            enable_stop_sells=False,
            tob_offset_ticks=TOB_OFFSET_TICKS,
            use_post_only=False,
            cancel_orders_on_stop=True,
            close_positions_on_stop=False,
            dry_run=DRY_RUN,
            log_data=False,
        ),
    )
    node.run()


if __name__ == "__main__":
    main()

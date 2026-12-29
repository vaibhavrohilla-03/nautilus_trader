# Zerodha Kite Connect

The Zerodha Kite Connect integration (`KITE`) connects NautilusTrader to Indian equity and
equity-derivatives markets (`NSE`, `BSE`, `NFO`, `BFO`) using the official `kiteconnect` Rust
crate (`v1.0.2`).

::::warning[Real Capital / No Testnet]

Kite Connect has **no paper trading or sandbox environment**. All live execution calls act on
real Zerodha accounts and real capital. Automated tests in this repository run exclusively against
local mock HTTP and WebSocket servers.

::::

::::note[Community / Experimental Tier]

This adapter wraps the external `kiteconnect` crate (`reqwest`, `tokio-tungstenite`, and internal
`tokio` timers), so HTTP, WebSocket, and timer execution sit outside NautilusTrader's deterministic
simulation (DST) seams. Only pure mapping, order translation, commission calculation, and state
reducer modules are gated by `.pre-commit-hooks/check_dst_conventions.sh`.

::::

## Prerequisites

- A Kite Connect developer app with a **static IP address whitelisted** on Zerodha for order
  placement.
- Understanding of exchange price bands, circuit limits, and Zerodha order caps:
  - 10 order placements/sec
  - 400 order placements/min
  - 5,000 order placements/day
  - Maximum 25 modifications per order (enforced locally before HTTP send)

## Authentication

Access tokens expire daily. Authenticate in a browser via:

```text
https://kite.zerodha.com/connect/login?api_key=<YOUR_API_KEY>&v=3
```

After login, supply either a pre-exchanged `access_token` (recommended when running both data and
execution clients, since `request_token` is single-use) or `request_token` + `api_secret` for a
one-time startup exchange (cached in memory for the current process and shared between data and
execution clients).

::::note[Network I/O during `LiveNode.build()`]

To register the real `KITE-<user_id>` account ID before `ExecutionEngine` registration,
`KiteExecutionClientFactory::create` (run during `LiveNode.build()`) performs session exchange
(when only `request_token` is provided) and `GET /user/profile` synchronously on the Nautilus
runtime. `LiveNode.build()` therefore fails immediately if Kite is unreachable or credentials are
invalid, consumes a single-use `request_token` at build time (requiring a fresh browser login if
the build later fails or the node is dropped without running), and blocks while holding the Python
GIL when called from Python.

::::

| Environment variable | Description                                     |
| :------------------- | :---------------------------------------------- |
| `KITE_API_KEY`       | Kite Connect API key                            |
| `KITE_ACCESS_TOKEN`  | Pre-authenticated daily access token            |
| `KITE_API_SECRET`    | API secret for startup `request_token` exchange |
| `KITE_REQUEST_TOKEN` | Single-use request token from browser login     |

Mid-session token auto-refresh is not supported in v1. If Kite returns `TokenException`, order
writes are not retried automatically; the adapter logs an error instructing the operator to
re-authenticate and restart.

## Identity, Exchanges, and Units

- **Execution client venue**: `KITE` (`handles_order_venue` returns `true` for configured
  exchanges).
- **Data client venue**: `None` (multi-exchange).
- **Account ID**: `KITE-<user_id>`, resolved dynamically from `GET /user/profile` when
  constructing the execution client.
- **OMS / Account type**: `OmsType.NETTING`, `AccountType.MARGIN`, currency `INR`.
- **Instrument ID format**: `<tradingsymbol>.<exchange>` verbatim (for example `INFY.NSE`,
  `NIFTY26JANFUT.NFO`, `NIFTY26JAN24500CE.NFO`).
- **Exchanges**: defaults to `["NSE", "BSE", "NFO", "BFO"]`.
- **Instrument types**: `EQ` (`Equity`), `FUT` (`FuturesContract`), `CE`/`PE` (`OptionContract`).
  `INDICES` rows (even when Kite labels `instrument_type = "EQ"`) and other segments are skipped.
- **Quantity units**:
  - Equities (`NSE`, `BSE`): shares (`lot_size = 1`, `multiplier = 1`).
  - Derivatives (`NFO`, `BFO`): **integer lots/contracts** in Nautilus with `multiplier = lot_size`
    read dynamically from Kite's instrument CSV. The adapter converts `lots <-> Kite units` at the
    REST/WebSocket boundary with exact divisibility checks (never rounding or truncating).
- **Products**: defaults to `equity_product = "CNC"` and `derivative_product = "NRML"` to avoid
  `MIS` automatic intraday square-off (~15:20 IST). Both are configurable (`CNC`, `NRML`, `MIS`,
  `MTF`).

## Rate Limiting

Four shared pacing gates in `RateLimiters` enforce conservative margins:

| Bucket       | Endpoints                                                                                                                              | Spacing                    |
| :----------- | :------------------------------------------------------------------------------------------------------------------------------------- | :------------------------- |
| `quote`      | `quote`, `ltp`, `ohlc`                                                                                                                 | 1,050 ms (1 req/s)         |
| `historical` | `historical_data`                                                                                                                      | 350 ms (3 req/s)           |
| `orders`     | `place_order`                                                                                                                          | 105 ms (10 req/s)          |
| `general`    | `orders`, `trades`, `order_trades`, `modify_order`, `cancel_order`, `positions`, `margins`, `profile`, `instruments*`, `order_charges` | 105 ms combined (10 req/s) |

## Capabilities and Limitations

| Capability                                       | Status                           | Notes                                                                                                                                                                                                                                              |
| :----------------------------------------------- | :------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Instruments                                      | Supported                        | Per-exchange CSV download with one-time full CSV fallback for open orders/positions                                                                                                                                                                |
| Live quotes (`QuoteTick`)                        | Supported                        | Derived from `Mode::Full` 184-byte depth packets only (snapshot cadence, not tick-by-tick)                                                                                                                                                         |
| Live book deltas (`OrderBookDeltas`)             | Supported                        | 5-level `Mode::Full` snapshots converted to clear + add deltas                                                                                                                                                                                     |
| Live trades (`TradeTick`)                        | Unsupported                      | Kite WS is a snapshot stream without trade IDs or aggressor side                                                                                                                                                                                   |
| Historical bars (`request_bars`)                 | Supported                        | Exact Kite intervals (`1/3/5/10/15/30` min, `1` hour, `1` day), chunked automatically with deduplication and IST conversion; `ts_event` uses bar close                                                                                             |
| Orders                                           | Supported                        | `regular` variety: `Market`, `Limit`, `StopMarket` (`SL-M`), `StopLimit` (`SL`), `Day` and `Ioc`                                                                                                                                                   |
| Order lists / brackets / CO / BO / AMO / GTT     | Unsupported                      | `submit_order_list` emits `OrderDenied` locally with zero HTTP requests                                                                                                                                                                            |
| `PostOnly`, `ReduceOnly`, `autoslice`, quote qty | Unsupported                      | Denied locally before submission (`autoslice` is forced `false`)                                                                                                                                                                                   |
| Liquidity side                                   | `NoLiquiditySide`                | Kite reports no maker/taker flag                                                                                                                                                                                                                   |
| Commissions                                      | Virtual contract-note calculator | Computed via telescoping prefix sums against `POST /charges/orders` (brokerage cap applied once per order, exact `Money` INR differences). May differ slightly from final exchange contract note rounding. Fails closed if `/charges/orders` fails |
| External orders (Kite app/web)                   | Reports only                     | Ignored for live strategy events; visible in reconciliation reports with `client_order_id = None`                                                                                                                                                  |
| Demat holdings (`holdings()`)                    | Excluded                         | Not included in `positions().net`; CNC delivery holdings do not appear as trading positions                                                                                                                                                        |
| Proxy URL                                        | Unsupported                      | `kiteconnect` builder has no proxy option; config rejects unknown fields                                                                                                                                                                           |
| Bulk position coverage                           | `false`                          | Conservative setting; absent positions are not assumed flat across exchanges/holdings                                                                                                                                                              |

## Configuration Example

```python
from nautilus_trader.adapters.kite import (
    KiteDataClientConfig,
    KiteDataClientFactory,
    KiteExecutionClientConfig,
    KiteExecutionClientFactory,
)
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import TraderId

node = (
    LiveNode.builder("KITE-LIVE-001", TraderId.from_str("TRADER-001"), Environment.LIVE)
    .add_data_client(
        None,
        KiteDataClientFactory(),
        KiteDataClientConfig(exchanges=["NSE", "NFO"]),
    )
    .add_exec_client(
        None,
        KiteExecutionClientFactory(),
        KiteExecutionClientConfig(
            exchanges=["NSE", "NFO"],
            equity_product="CNC",
            derivative_product="NRML",
        ),
    )
    .build()
)
```

Note: documentation site navigation is maintained externally (`nautechsystems/nautilus_docs` via
`.github/workflows/build-docs.yml`).

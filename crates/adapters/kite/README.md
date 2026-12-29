# nautilus-kite

[NautilusTrader](https://nautilustrader.io) adapter for [Zerodha Kite Connect](https://kite.trade) v3.

Community/experimental tier adapter wrapping the `kiteconnect` Rust crate for Indian equities
(`NSE`, `BSE`) and derivatives (`NFO`, `BFO`). HTTP, WebSocket, and internal timers run inside
`kiteconnect`, outside Nautilus deterministic simulation seams.

Kite Connect has no paper trading or testnet environment. Automated tests run exclusively against
local mock HTTP and WebSocket servers.

## Configuration

See the [integration guide](../../../docs/integrations/kite.md) for client settings,
credentials, and connection setup.

## Feature flags

Feature flags control code inclusion for Rust builds and Python bindings:

- `extension-module`: Builds as a Python extension module.
- `high-precision` (default): Enables
  [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
  to use 128-bit value types.
- `python`: Enables Python bindings from [PyO3](https://pyo3.rs).

## Documentation

- [Integration guide](../../../docs/integrations/kite.md)
- [Python examples](../../../examples/live/kite/)

## License

The source code for NautilusTrader is available under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

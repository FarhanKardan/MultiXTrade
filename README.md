# Aping Trading Backend

This project is a modular backend service written in Go, designed to provide gRPC APIs for trading on major cryptocurrency exchanges such as Binance, BitMEX, and Bybit.

## Features
- **gRPC Trading APIs:** Standardized API to place and manage crypto orders (buy/sell, limit, market, etc.)
- **Multi-exchange Support:** Easily extendable support for exchanges like Binance (primary), BitMEX, and Bybit
- **Configurable Environments:** Uses YAML configuration for environment setup. Example in `/pkg/environment/configs/`
- **Proxy Support:** Option to proxy requests via internal or external endpoints
- **Integration Ready:** Can be tested and developed with tools such as BloomRPC

## Quick Start
1. **Copy the default config for Binance:**
   ```bash
   cp pkg/environment/configs/config.yml.dist pkg/environment/configs/config.yml
   ```
2. **Adjust configuration as needed in `pkg/environment/configs/config.yml`.**
3. **Run the gRPC server:**
   ```bash
   go run pkg/environment/cmd/cmd.go
   ```
4. **Test APIs using BloomRPC or other gRPC clients.**
   - Payload and metadata examples are available in `TRADING_SERVICE.md`.

## Example Order Payload (Binance)
```json
{
  "event": "ORDER_EVENT_NEW_ORDER",
  "request": {
    "service": "ORDER_SERVICE_BINANCE",
    "symbol": "BTCUSDT",
    "side": "ORDER_SIDE_SELL",
    "type": "ORDER_TYPE_LIMIT",
    "time_in_force": "ORDER_TIME_IN_FORCE_GTC",
    "quantity": "0.01",
    "new_client_order_id": "my_test_bloomrpc",
    "price": "9000"
  }
}
```

## Project Structure
- `/cmd/` – Entrypoint and main command
- `/pkg/` – Core source (dashboard, environment, general, platform, resource)
- `/internal/` – Internal API trading logic for different exchanges
- `/proto/` – gRPC protobuf files for API surface

## For More Details
See `TRADING_SERVICE.md` for configuration, enum values, and API examples.

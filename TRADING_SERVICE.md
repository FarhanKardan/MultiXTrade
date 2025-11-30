## NewOrder Binance gRPC service

### Configuration
Example configuration yaml file
```yaml
env: dev 

binance:
  api_base_url: https://testnet.binance.vision
  proxy:
    internal: true
    external: 127.0.0.1:3000
```

* Create a configfile from `pkg/environment/configs/config.yml.dist` to `pkg/environment/configs/config.yml`
```bash
$ cp pkg/environment/configs/config.yml.dist pkg/environment/configs/config.yml
```

### Run server
Start the gRPC development server
```bash
$ go run pkg/environment/cmd/cmd.go
```

### BloomRPC
BloomRPC examples

### ENUMS

#### OrderService
```
ORDER_SERVICE_UNSPECIFIED
ORDER_SERVICE_BINANCE
```

#### OrderStatus
```
ORDER_STATUS_FILLED
ORDER_STATUS_SUCCESS
ORDER_STATUS_NEW
ORDER_STATUS_PARTIALLY_FAILED
ORDER_STATUS_FAILED
ORDER_STATUS_CANCELED
ORDER_STATUS_PENDING_CANCEL
ORDER_STATUS_REJECTED
ORDER_STATUS_EXPIRED
```

#### OrderTimeInForce
```
ORDER_TIME_IN_FORCE_GTC
ORDER_TIME_IN_FORCE_IOC
ORDER_TIME_IN_FORCE_FOK
```

#### OrderType
```
ORDER_TYPE_LIMIT
ORDER_TYPE_MARKET
ORDER_TYPE_LIMIT_MAKER
ORDER_TYPE_STOP_LOSS
ORDER_TYPE_STOP_LOSS_LIMIT
ORDER_TYPE_TAKE_PROFIT
ORDER_TYPE_TAKE_PROFIT_LIMIT
```

#### OrderSide
```
ORDER_SIDE_SELL
ORDER_SIDE_BUY
```

* BloomRPC payload example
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

BloomRPC metadata example
```json
{
  "api-key": "",
  "api-secret": ""
}
```

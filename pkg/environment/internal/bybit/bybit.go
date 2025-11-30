// Package bybit Implements Bybit Api
// https://bybit-exchange.github.io/docs/inverse/#t-introduction
package bybit

import (
	"context"
	"time"

	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
)

const (
	BUY  = "Buy"
	SELL = "Sell"

	LIMIT  = "Limit"
	MARKET = "Market"

	GTC = "GoodTillCancel"
	IOC = "ImmediateOrCancel"
	FOK = "FillOrKill"
	POC = "PostOnly"

	NEW             = "New"
	CANCELED        = "Cancelled"
	CREATED         = "Created"
	REJECTED        = "Rejected"
	FILLED          = "Filled"
	PartiallyFilled = "PartiallyFilled"
)

type Server struct {
	ctx              context.Context
	client           Client
	serverTimeOffset int64
	proto.UnimplementedBybitHTTPServiceServer
}

// NewServer a new bybit server , gets api key and secret from incoming context
func NewServer(ctx context.Context) (*Server, error) {

	client := *NewClient(Host, APIInverseV2)
	tn, err := getTimeNow(&client)
	if err != nil {
		return nil, errors.Wrap(err, "can't sync time with bybit time server")
	}
	serverTimeOffset := tn - time.Now().UnixNano()/1e6
	return &Server{ctx: ctx, client: client, serverTimeOffset: serverTimeOffset}, err
}

// Exchange url
const (
	Host              = "api.bybit.com"
	HostBackup        = "api.bytick.com"
	HostTestnet       = "api-testnet.bybit.com"
	APIInverseV2      = "/v2/"
	APILinear         = "/linear/"
	APIInverseFutures = "/futures"
	APISpot           = "/spot/"
	APIAccountAsset   = "/account_asset/"
)

// Endpoints
const (
	timeNow             = "public/time"
	privateOrderCreate  = "private/order/create"
	privateOrder        = "private/order"
	privateOrderList    = "private/order/list"
	privatePositionList = "private/position/list"
)

// Rate-limit headers
// const (
// remaining = "rate_limit_status"
// reset     = "rate_limit_reset_ms"
// )

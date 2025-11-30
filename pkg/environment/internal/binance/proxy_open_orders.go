package binance

import (
	"context"
	"fmt"
	"strconv"

	"git.aping.dev/back-end/pkg/environment/pkg/config"
	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
	"google.golang.org/grpc"
)

func HandleOpenOrders(ctx context.Context, cfg *config.ConfMap, req *proto.ExchangeHTTPGetOpenOrdersRequest) ([]*proto.Order, error) {
	var openOrders []*proto.Order

	conn, err := grpc.Dial(cfg.External, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("could not dialing grpc.server: %v", err)
	}

	copyCtx, _ := credentials.CopyContext(ctx)

	binanceReq := &proto.GetBinanceFAPV1OpenOrdersRequest{
		Symbol: req.Symbol.Symbol,
	}

	openOrdersResp := new(proto.GetBinanceFAPV1OpenOrdersResponse)
	err = conn.Invoke(copyCtx, "/proto.BinanceHTTPService/GetBinanceFAPIV1OpenOrders", binanceReq, openOrdersResp)
	if err != nil {
		return nil, err
	}

	for _, order := range openOrdersResp.Orders {
		var orderType proto.ORDER_TYPE

		if order.Type == "LIMIT" {
			orderType = proto.ORDER_TYPE_LIMIT
		} else if order.Type == "MARKET" {
			orderType = proto.ORDER_TYPE_MARKET
		} else {
			orderType = proto.ORDER_TYPE_CONDITIONAL
		}

		var side proto.SIDE

		if order.Side == "BUY" {
			side = proto.SIDE_BUY
		} else if order.Side == "SELL" {
			side = proto.SIDE_SELL
		}

		var tif proto.TIME_IN_FORCE

		if order.TimeInForce == "GTC" {
			tif = proto.TIME_IN_FORCE_GTC
		} else if order.TimeInForce == "FOK" {
			tif = proto.TIME_IN_FORCE_FOK
		} else if order.TimeInForce == "IOC" {
			tif = proto.TIME_IN_FORCE_IOC
		} else if order.TimeInForce == "POC" {
			tif = proto.TIME_IN_FORCE_POC
		}

		var status proto.ORDER_STATUS
		if order.Status == "NEW" {
			status = proto.ORDER_STATUS_NEW
		} else if order.Status == "REJECTED" {
			status = proto.ORDER_STATUS_REJECTED
		} else if order.Status == "PARTIALLY_FILLED" {
			status = proto.ORDER_STATUS_PARTIALLY_FILLED
		} else if order.Status == "FILLED" {
			status = proto.ORDER_STATUS_FILLED
		} else if order.Status == "CANCELED" {
			status = proto.ORDER_STATUS_CANCELLED
		}

		orderResp := proto.Order{
			Symbol: &proto.Pair{
				Symbol:    order.Symbol,
				Delimiter: "",
			},
			OrderType:    orderType,
			Side:         side,
			Status:       status,
			Price:        order.Price,
			Quantity:     order.OrigQty,
			LeavesQty:    order.ExecutedQty,
			OrigQuantity: order.OrigQty,
			Tif:          tif,
			OrderId:      strconv.FormatInt(order.OrderId, 10),
		}

		openOrders = append(openOrders, &orderResp)
	}

	return openOrders, nil
}

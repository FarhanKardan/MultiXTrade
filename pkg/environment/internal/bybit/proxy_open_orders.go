package bybit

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

	bybitReq := &proto.GetBybitV2PrivateOrderRequest{
		Symbol: req.Symbol.Symbol,
	}

	openOrdersResp := new(proto.GetBybitV2PrivateOrderResponse)
	err = conn.Invoke(copyCtx, "/proto.BybitHTTPService/GetBybitV2PrivateOrder", bybitReq, openOrdersResp)
	if err != nil {
		return nil, err
	}

	for _, order := range openOrdersResp.Result {
		var orderType proto.ORDER_TYPE

		if order.OrderType == LIMIT {
			orderType = proto.ORDER_TYPE_LIMIT
		} else if order.OrderType == MARKET {
			orderType = proto.ORDER_TYPE_MARKET
		} else {
			orderType = proto.ORDER_TYPE_CONDITIONAL
		}

		var side proto.SIDE

		if order.Side == BUY {
			side = proto.SIDE_BUY
		} else if order.Side == SELL {
			side = proto.SIDE_SELL
		}

		var tif proto.TIME_IN_FORCE

		if order.TimeInForce == GTC {
			tif = proto.TIME_IN_FORCE_GTC
		} else if order.TimeInForce == FOK {
			tif = proto.TIME_IN_FORCE_FOK
		} else if order.TimeInForce == IOC {
			tif = proto.TIME_IN_FORCE_IOC
		} else if order.TimeInForce == POC {
			tif = proto.TIME_IN_FORCE_POC
		}

		var status proto.ORDER_STATUS
		if order.OrderStatus == CREATED {
			status = proto.ORDER_STATUS_NEW
		} else if order.OrderStatus == NEW {
			status = proto.ORDER_STATUS_NEW
		} else if order.OrderStatus == REJECTED {
			status = proto.ORDER_STATUS_REJECTED
		} else if order.OrderStatus == PartiallyFilled {
			status = proto.ORDER_STATUS_PARTIALLY_FILLED
		} else if order.OrderStatus == FILLED {
			status = proto.ORDER_STATUS_FILLED
		} else if order.OrderStatus == CANCELED {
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
			Quantity:     strconv.FormatInt(order.Qty, 10),
			LeavesQty:    strconv.FormatInt(order.LeavesQty, 10),
			OrigQuantity: strconv.FormatInt(order.Qty, 10),
			Tif:          tif,
			OrderId:      order.OrderId,
		}

		openOrders = append(openOrders, &orderResp)
	}

	return openOrders, nil
}

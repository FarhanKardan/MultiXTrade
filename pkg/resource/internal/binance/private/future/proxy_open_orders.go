package future

import (
	"context"
	"fmt"
	"strconv"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/pkg/general/pkg/currency"
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
	"google.golang.org/grpc"
	pb "google.golang.org/protobuf/proto"
)

type OpenOrder struct {
	cc         *grpc.ClientConn
	ctx        context.Context
	OpenOrders map[string]*proto.Order
}

func ProxyOpenOrders(ctx context.Context, cfg *config.ConfMap) *prxy.ClientRegistration {
	copyCtx, err := credentials.CopyContext(ctx)
	if err != nil {
		fmt.Println(err)
	}

	p := OpenOrder{OpenOrders: make(map[string]*proto.Order)}

	conn, err := grpc.Dial(cfg.Binance.OrderBaseURL, grpc.WithInsecure())
	if err != nil {
		return nil
	}

	p.ctx = copyCtx
	p.cc = conn

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Binance.Proxy.External, "proto.BinancePrivateFutureService",
			"Order", false),
		InputWrapper:  p.inputWrapper(),
		PreWrapper:    p.preWrapper(),
		OutputWrapper: p.outputWrapper(),
	}

	return client
}

func (op *OpenOrder) preWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		openOrders, err := op.GetOpenOrders()
		if err != nil {
			return nil, err
		}

		for _, openOrder := range openOrders.OpenOrders {
			op.OpenOrders[openOrder.OrderId] = openOrder
		}

		openOrdersEvent := op.GetOpenOrdersEvent()
		return openOrdersEvent, nil
	}
}

func (op *OpenOrder) inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		event := new(proto.ExchangePrivateRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		return &proto.BinancePrivateFutureRequest{}, nil
	}
}

func (op *OpenOrder) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		event := new(proto.BinanceFutureOrder)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		fmt.Println("OUTPUT WRAPPER called")

		pair, err := currency.NewWithSymbolString(event.Symbol.Symbol)
		if err != nil {
			return nil, err
		}

		var orderType proto.ORDER_TYPE

		if event.OrderType == "LIMIT" {
			orderType = proto.ORDER_TYPE_LIMIT
		} else if event.OrderType == "MARKET" {
			orderType = proto.ORDER_TYPE_MARKET
		} else {
			orderType = proto.ORDER_TYPE_CONDITIONAL
		}

		var side proto.SIDE

		if event.Side == "BUY" {
			side = proto.SIDE_BUY
		} else if event.Side == "SELL" {
			side = proto.SIDE_SELL
		}

		var tif proto.TIME_IN_FORCE

		if event.TimeInForce == "GTC" {
			tif = proto.TIME_IN_FORCE_GTC
		} else if event.TimeInForce == "FOK" {
			tif = proto.TIME_IN_FORCE_FOK
		} else if event.TimeInForce == "IOC" {
			tif = proto.TIME_IN_FORCE_IOC
		} else if event.TimeInForce == "POC" {
			tif = proto.TIME_IN_FORCE_POC
		}

		var status proto.ORDER_STATUS
		if event.OrderStatus == "NEW" {
			status = proto.ORDER_STATUS_NEW
		} else if event.OrderStatus == "REJECTED" {
			status = proto.ORDER_STATUS_REJECTED
		} else if event.OrderStatus == "PARTIALLY_FILLED" {
			status = proto.ORDER_STATUS_PARTIALLY_FILLED
		} else if event.OrderStatus == "FILLED" {
			status = proto.ORDER_STATUS_FILLED
		} else if event.OrderStatus == "CANCELED" {
			status = proto.ORDER_STATUS_CANCELLED
		}

		if status == proto.ORDER_STATUS_NEW {
			_, ok := op.OpenOrders[strconv.FormatInt(event.OrderId, 10)]
			if !ok {
				order := &proto.Order{
					Symbol: &proto.Pair{
						Symbol:    pair.Raw(),
						Delimiter: pair.Delimiter,
					},
					OrderType:    orderType,
					Side:         side,
					Status:       status,
					Price:        event.OriginalPrice,
					Quantity:     event.OriginalQuantity,
					LeavesQty:    event.OrderFilledAccumulatedQuantity,
					OrigQuantity: event.OriginalQuantity,
					Tif:          tif,
					OrderId:      strconv.FormatInt(event.OrderId, 10),
				}

				op.OpenOrders[strconv.FormatInt(event.OrderId, 10)] = order
				openOrdersEvent := op.GetOpenOrdersEvent()

				return openOrdersEvent, nil
			}
		} else if status == proto.ORDER_STATUS_PARTIALLY_FILLED {
			_, ok := op.OpenOrders[strconv.FormatInt(event.OrderId, 10)]
			if ok {
				order := &proto.Order{
					Symbol: &proto.Pair{
						Symbol:    pair.Raw(),
						Delimiter: pair.Delimiter,
					},
					OrderType:    orderType,
					Side:         side,
					Status:       status,
					Price:        event.OriginalPrice,
					Quantity:     event.OriginalQuantity,
					LeavesQty:    event.OrderFilledAccumulatedQuantity,
					OrigQuantity: event.OriginalQuantity,
					Tif:          tif,
					OrderId:      strconv.FormatInt(event.OrderId, 10),
				}

				op.OpenOrders[strconv.FormatInt(event.OrderId, 10)] = order
				openOrdersEvent := op.GetOpenOrdersEvent()

				return openOrdersEvent, nil
			}
		} else if status == proto.ORDER_STATUS_FILLED {
			delete(op.OpenOrders, strconv.FormatInt(event.OrderId, 10))
			openOrdersEvent := op.GetOpenOrdersEvent()

			return openOrdersEvent, nil
		} else if status == proto.ORDER_STATUS_CANCELLED {
			delete(op.OpenOrders, strconv.FormatInt(event.OrderId, 10))
			openOrdersEvent := op.GetOpenOrdersEvent()

			return openOrdersEvent, nil
		}

		openOrdersEvent := op.GetOpenOrdersEvent()
		return openOrdersEvent, nil
	}
}

func (op *OpenOrder) GetOpenOrdersEvent() *proto.ExchangePrivateOpenOrdersResponse {
	var openOrders []*proto.Order
	for _, v := range op.OpenOrders {
		openOrders = append(openOrders, v)
	}

	openOrdersEvent := new(proto.ExchangePrivateOpenOrdersResponse)
	openOrdersEvent.OpenOrders = openOrders
	openOrdersEvent.Exchange = proto.EXCHANGE_NAME_BINANCE

	return openOrdersEvent
}

func (op *OpenOrder) GetOpenOrders() (*proto.ExchangeHTTPGetOpenOrdersResponse, error) {
	req := new(proto.ExchangeHTTPGetOpenOrdersRequest)
	out := new(proto.ExchangeHTTPGetOpenOrdersResponse)

	req.Exchange = proto.EXCHANGE_NAME_BINANCE
	req.Symbol = &proto.Pair{
		Symbol:    "BTCUSDT",
		Delimiter: "-",
	}

	err := op.cc.Invoke(op.ctx, "/proto.ExchangeHTTPService/GetOpenOrders", req, out)
	if err != nil {
		return nil, err
	}

	return out, nil
}

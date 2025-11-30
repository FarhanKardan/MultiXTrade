package bybit

import (
	"context"
	"fmt"
	"strconv"

	"git.aping.dev/back-end/pkg/general/pkg/currency"
	"google.golang.org/grpc"

	"git.aping.dev/back-end/pkg/environment/pkg/config"
	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	"git.aping.dev/back-end/proto"
	pb "google.golang.org/protobuf/proto"
)

type NewOrder struct {
}

func HTTPNewOrder(ctx context.Context, cfg *config.ConfMap, req *proto.ExchangeHTTPNewOrderRequest) (*proto.Order, error) {
	bybitReq, err := CreateOrderReq(req)
	if err != nil {
		return nil, err
	}

	conn, err := grpc.Dial(cfg.External, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("could not dialing grpc.server: %v", err)
	}

	copyCtx, _ := credentials.CopyContext(ctx)

	orderResult := new(proto.PostBybitV2PrivateOrderResponse)
	err = conn.Invoke(copyCtx, "/proto.BybitHTTPService/PostBybitV2PrivateOrder", bybitReq, orderResult)
	if err != nil {
		return nil, err
	}

	order, _ := CreateOrderResp(orderResult)

	return order, nil
}

func HTTPNewOrderBidirectional(ctx context.Context, cfg *config.ConfMap) *prxy.ClientRegistration {
	copyCtx, err := credentials.CopyContext(ctx)
	if err != nil {
		fmt.Println(err)
	}

	n := NewOrder{}

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.External, "proto.BybitHTTPService",
			"PostBybitV2PrivateOrder", true),
		InputWrapper:  n.inputWrapper(),
		OutputWrapper: n.outputWrapper(),
	}

	return client
}

func (n *NewOrder) inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		event := new(proto.ExchangeHTTPNewOrderRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		bybitReq, err := CreateOrderReq(event)
		return bybitReq, err
	}
}

func (n *NewOrder) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		result := new(proto.PostBybitV2PrivateOrderResponse)
		if err := msg.UnmarshalTo(result); nil != err {
			return nil, err
		}

		order, _ := CreateOrderResp(result)

		resp := &proto.ExchangeHTTPNewOrderResponse{ApiKey: "xxx", Payload: order}

		return resp, nil
	}
}

func CreateOrderReq(req *proto.ExchangeHTTPNewOrderRequest) (*proto.PostBybitV2PrivateOrderRequest, error) {
	switch ot := req.OrderType.(type) {
	case *proto.ExchangeHTTPNewOrderRequest_LimitOrderReq:
		qty, err := strconv.ParseInt(ot.LimitOrderReq.Quantity, 10, 64)
		if err != nil {
			return nil, err
		}

		price, err := strconv.ParseFloat(ot.LimitOrderReq.Price, 64)
		if err != nil {
			return nil, err
		}

		var side = ""
		if ot.LimitOrderReq.Side == proto.SIDE_BUY {
			side = BUY
		} else if ot.LimitOrderReq.Side == proto.SIDE_SELL {
			side = SELL
		}

		var tif = GTC
		if req.Tif == proto.TIME_IN_FORCE_IOC {
			tif = IOC
		} else if req.Tif == proto.TIME_IN_FORCE_FOK {
			tif = FOK
		} else if req.Tif == proto.TIME_IN_FORCE_POC {
			tif = POC
		}

		return &proto.PostBybitV2PrivateOrderRequest{
			Side:        side,
			Symbol:      req.Symbol.Symbol,
			OrderType:   LIMIT,
			Qty:         qty,
			Price:       price,
			TimeInForce: tif,
			ReduceOnly:  req.ReduceOnly,
		}, nil
	case *proto.ExchangeHTTPNewOrderRequest_MarketOrderReq:
		qty, err := strconv.ParseInt(ot.MarketOrderReq.Quantity, 10, 64)
		if err != nil {
			return nil, err
		}

		var side = ""
		if ot.MarketOrderReq.Side == proto.SIDE_BUY {
			side = BUY
		} else if ot.MarketOrderReq.Side == proto.SIDE_SELL {
			side = SELL
		}

		var tif = GTC
		if req.Tif == proto.TIME_IN_FORCE_IOC {
			tif = IOC
		} else if req.Tif == proto.TIME_IN_FORCE_FOK {
			tif = FOK
		} else if req.Tif == proto.TIME_IN_FORCE_POC {
			tif = POC
		}

		return &proto.PostBybitV2PrivateOrderRequest{
			Side:        side,
			Symbol:      req.Symbol.Symbol,
			OrderType:   MARKET,
			Qty:         qty,
			TimeInForce: tif,
			ReduceOnly:  req.ReduceOnly,
		}, nil
	default:
		return &proto.PostBybitV2PrivateOrderRequest{}, nil
	}
}

func CreateOrderResp(in *proto.PostBybitV2PrivateOrderResponse) (*proto.Order, error) {
	order := in.Result
	if order == nil {
		return nil, nil
	}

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

	symbol := order.Symbol
	delimiter := ""

	pair, err := currency.NewWithSymbolString(order.Symbol)
	if err != nil {
		fmt.Println(err)
	} else {
		symbol = pair.Raw()
		delimiter = pair.Delimiter
	}

	orderResp := &proto.Order{
		Symbol: &proto.Pair{
			Symbol:    symbol,
			Delimiter: delimiter,
		},
		OrderType:    orderType,
		Side:         side,
		Status:       status,
		Price:        fmt.Sprintf("%f", order.Price),
		Quantity:     strconv.FormatInt(order.Qty, 10),
		LeavesQty:    strconv.FormatInt(order.LeavesQty, 10),
		OrigQuantity: strconv.FormatInt(order.Qty, 10),
		Tif:          tif,
		OrderId:      order.OrderId,
	}

	return orderResp, nil
}

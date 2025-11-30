package binance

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

func HTTPNewOrder(ctx context.Context, cfg *config.ConfMap, req *proto.ExchangeHTTPNewOrderRequest) (*proto.Order, error) {
	binanceReq, err := CreateOrderReq(req)
	if err != nil {
		return nil, err
	}

	conn, err := grpc.Dial(cfg.External, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("could not dialing grpc.server: %v", err)
	}

	copyCtx, _ := credentials.CopyContext(ctx)

	orderResult := new(proto.PostBinanceFAPIV1OrderResponse)
	err = conn.Invoke(copyCtx, "/proto.BinanceHTTPService/PostBinanceFAPIV1Order", binanceReq, orderResult)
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

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.External, "proto.BinanceHTTPService",
			"PostBinanceFAPIV1Order", true),
		InputWrapper:  inputWrapper(),
		OutputWrapper: outputWrapper(),
	}

	return client
}

func inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		event := new(proto.ExchangeHTTPNewOrderRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		binanceReq, err := CreateOrderReq(event)
		return binanceReq, err
	}
}

func outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		result := new(proto.PostBinanceFAPIV1OrderResponse)
		if err := msg.UnmarshalTo(result); nil != err {
			return nil, err
		}

		order, _ := CreateOrderResp(result)

		return &proto.ExchangeHTTPNewOrderResponse{
			ApiKey:  "xxx",
			Payload: order,
		}, nil
	}
}

func CreateOrderReq(req *proto.ExchangeHTTPNewOrderRequest) (*proto.PostBinanceFAPIV1OrderRequest, error) {
	switch ot := req.OrderType.(type) {
	case *proto.ExchangeHTTPNewOrderRequest_LimitOrderReq:
		qty, err := strconv.ParseFloat(ot.LimitOrderReq.Quantity, 64)
		if err != nil {
			return nil, err
		}

		price, err := strconv.ParseFloat(ot.LimitOrderReq.Price, 64)
		if err != nil {
			return nil, err
		}

		if req.Tif == proto.TIME_IN_FORCE_POC {
			return nil, fmt.Errorf("exchange Binance does not support time_in_force POC")
		}

		var reduceOnly = "false"
		if req.ReduceOnly {
			reduceOnly = "true"
		}

		return &proto.PostBinanceFAPIV1OrderRequest{
			Symbol:      req.Symbol.Symbol,
			Side:        ot.LimitOrderReq.Side.String(),
			Type:        LIMIT,
			TimeInForce: req.Tif.String(),
			Quantity:    float32(qty),
			ReduceOnly:  reduceOnly,
			Price:       float32(price),
		}, nil
	case *proto.ExchangeHTTPNewOrderRequest_MarketOrderReq:
		qty, err := strconv.ParseFloat(ot.MarketOrderReq.Quantity, 64)
		if err != nil {
			return nil, err
		}

		if req.Tif == proto.TIME_IN_FORCE_POC {
			return nil, fmt.Errorf("exchange Binance does not support time_in_force POC")
		}

		var reduceOnly = "false"
		if req.ReduceOnly {
			reduceOnly = "true"
		}

		return &proto.PostBinanceFAPIV1OrderRequest{
			Symbol:     req.Symbol.Symbol,
			Side:       ot.MarketOrderReq.Side.String(),
			Type:       MARKET,
			Quantity:   float32(qty),
			ReduceOnly: reduceOnly,
		}, nil
	default:
		return &proto.PostBinanceFAPIV1OrderRequest{}, nil
	}
}

func CreateOrderResp(in *proto.PostBinanceFAPIV1OrderResponse) (*proto.Order, error) {
	orderResp := in.Order

	var orderType proto.ORDER_TYPE

	if orderResp.Type == LIMIT {
		orderType = proto.ORDER_TYPE_LIMIT
	} else if orderResp.Type == MARKET {
		orderType = proto.ORDER_TYPE_MARKET
	} else {
		orderType = proto.ORDER_TYPE_CONDITIONAL
	}

	var side proto.SIDE

	if orderResp.Side == BUY {
		side = proto.SIDE_BUY
	} else if orderResp.Side == SELL {
		side = proto.SIDE_SELL
	}

	var tif proto.TIME_IN_FORCE

	if orderResp.TimeInForce == GTC {
		tif = proto.TIME_IN_FORCE_GTC
	} else if orderResp.TimeInForce == FOK {
		tif = proto.TIME_IN_FORCE_FOK
	} else if orderResp.TimeInForce == IOC {
		tif = proto.TIME_IN_FORCE_IOC
	} else if orderResp.TimeInForce == POC {
		tif = proto.TIME_IN_FORCE_POC
	}

	var status proto.ORDER_STATUS
	if orderResp.Status == NEW {
		status = proto.ORDER_STATUS_NEW
	} else if orderResp.Status == REJECTED {
		status = proto.ORDER_STATUS_REJECTED
	} else if orderResp.Status == PartiallyFilled {
		status = proto.ORDER_STATUS_PARTIALLY_FILLED
	} else if orderResp.Status == FILLED {
		status = proto.ORDER_STATUS_FILLED
	} else if orderResp.Status == CANCELED {
		status = proto.ORDER_STATUS_CANCELLED
	}

	symbol := orderResp.Symbol
	delimiter := ""

	pair, err := currency.NewWithSymbolString(orderResp.Symbol)
	if err != nil {
		fmt.Println(err)
	} else {
		symbol = pair.Raw()
		delimiter = pair.Delimiter
	}

	order := &proto.Order{
		Symbol: &proto.Pair{
			Symbol:    symbol,
			Delimiter: delimiter,
		},
		OrderType:    orderType,
		Side:         side,
		Status:       status,
		Price:        orderResp.Price,
		Quantity:     orderResp.OrigQty,
		LeavesQty:    orderResp.ExecutedQty,
		OrigQuantity: orderResp.OrigQty,
		Tif:          tif,
		OrderId:      strconv.FormatInt(orderResp.OrderId, 10),
	}

	return order, nil
}

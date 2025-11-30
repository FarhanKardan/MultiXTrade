package private

import (
	"context"

	"git.aping.dev/back-end/pkg/environment/internal/binance"
	"git.aping.dev/back-end/pkg/environment/internal/bybit"
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	"git.aping.dev/back-end/proto"
)

func (s *Service) NewOrderBidirectional(stream proto.ExchangeHTTPService_NewOrderBidirectionalServer) error {
	handler := prxy.NewGrpcHandler(stream)

	handler.SetClientIdentification(func(data prxy.ProtoBytes) (prxy.ClientKey, error) {
		msg := new(proto.ExchangeHTTPNewOrderRequest)
		if err := data.UnmarshalTo(msg); err != nil {
			return prxy.ClientKeyUnspecified, err
		}

		switch msg.Exchange {
		case proto.EXCHANGE_NAME_BINANCE:
			return "BINANCE", nil
		case proto.EXCHANGE_NAME_BYBIT:
			return "BYBIT", nil
		}

		return prxy.ClientKeyUnspecified, nil
	})

	handler.RegisterClient("BINANCE", binance.HTTPNewOrderBidirectional(stream.Context(), s.cfg))
	handler.RegisterClient("BYBIT", bybit.HTTPNewOrderBidirectional(stream.Context(), s.cfg))

	err := handler.HandleBiDirectional()
	if err != nil {
		return err
	}
	return nil
}

func (s *Service) NewOrder(ctx context.Context, req *proto.ExchangeHTTPNewOrderRequest) (*proto.ExchangeHTTPNewOrderResponse, error) {
	switch req.Exchange {
	case proto.EXCHANGE_NAME_BINANCE:
		order, err := binance.HTTPNewOrder(ctx, s.cfg, req)
		if err != nil {
			return nil, err
		}

		return &proto.ExchangeHTTPNewOrderResponse{
			ApiKey:  "xxx",
			Payload: order,
		}, nil
	case proto.EXCHANGE_NAME_BYBIT:
		order, err := bybit.HTTPNewOrder(ctx, s.cfg, req)
		if err != nil {
			return nil, err
		}

		return &proto.ExchangeHTTPNewOrderResponse{
			ApiKey:  "xxx",
			Payload: order,
		}, nil
	}

	return &proto.ExchangeHTTPNewOrderResponse{
		ApiKey:  "xxx",
		Payload: nil,
	}, nil
}

func (s *Service) GetOpenOrders(ctx context.Context, req *proto.ExchangeHTTPGetOpenOrdersRequest) (*proto.ExchangeHTTPGetOpenOrdersResponse, error) {
	var openOrders []*proto.Order

	switch req.Exchange {
	case proto.EXCHANGE_NAME_BINANCE:
		orders, err := binance.HandleOpenOrders(ctx, s.cfg, req)
		if err != nil {
			return nil, err
		}

		openOrders = orders
	case proto.EXCHANGE_NAME_BYBIT:
		orders, err := bybit.HandleOpenOrders(ctx, s.cfg, req)
		if err != nil {
			return nil, err
		}

		openOrders = orders
	}

	return &proto.ExchangeHTTPGetOpenOrdersResponse{OpenOrders: openOrders}, nil
}

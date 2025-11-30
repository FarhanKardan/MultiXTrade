package future

import (
	"context"
	"fmt"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/pkg/general/pkg/currency"
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
	pb "google.golang.org/protobuf/proto"
)

func ProxyTrade(ctx context.Context, cfg *config.ConfMap) *prxy.ClientRegistration {
	copyCtx, err := credentials.CopyContext(ctx)
	if err != nil {
		fmt.Println(err)
	}

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Binance.Proxy.External, "proto.BinancePublicFutureService",
			"Trades", false),
		PreWrapper:    preWrapper(),
		InputWrapper:  inputWrapper(),
		OutputWrapper: outputWrapper(),
	}

	return client
}

func preWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		return nil, nil
	}
}

func inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		event := new(proto.ExchangePublicRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		return &proto.BinancePublicFutureRequest{
			Symbol: event.Symbol,
		}, nil
	}
}

func outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		trade := new(proto.BinanceFutureTrade)
		if err := msg.UnmarshalTo(trade); nil != err {
			return nil, err
		}

		pair, err := currency.NewWithSymbolString(trade.Symbol.Symbol)
		if err != nil {
			return nil, err
		}

		var side = proto.SIDE_BUY

		var tickDirection = proto.TICK_DIRECTION_PLUS

		tradeProto := &proto.Trade{
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Side:          side,
			Price:         trade.Price,
			Quantity:      trade.Quantity,
			TickDirection: tickDirection,
			Timestamp:     trade.TradeTime,
		}

		resp := &proto.ExchangePublicTradeResponse{
			Exchange: proto.EXCHANGE_NAME_BINANCE,
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Trade: tradeProto,
		}

		return resp, nil
	}
}

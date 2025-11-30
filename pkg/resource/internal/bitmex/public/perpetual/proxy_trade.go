package perpetual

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

type Trade struct {
}

func ProxyTrade(ctx context.Context, cfg *config.ConfMap) *prxy.ClientRegistration {
	copyCtx, err := credentials.CopyContext(ctx)
	if err != nil {
		fmt.Println(err)
	}

	t := Trade{}

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Bitmex.Proxy.External, "proto.BitmexPublicPerpetualService",
			"Trades", false),
		PreWrapper:    t.preWrapper(),
		InputWrapper:  t.inputWrapper(),
		OutputWrapper: t.outputWrapper(),
	}

	return client
}

func (t *Trade) preWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		return nil, nil
	}
}

func (t *Trade) inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		event := new(proto.ExchangePublicRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		return &proto.BitmexPublicPerpetualRequest{
			Symbol: event.Symbol,
		}, nil
	}
}

func (t *Trade) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		trade := new(proto.BitmexPerpetualTrade)
		if err := msg.UnmarshalTo(trade); nil != err {
			return nil, err
		}

		pair, err := currency.NewWithSymbolString(trade.Symbol.Symbol)
		if err != nil {
			return nil, err
		}

		var side proto.SIDE
		if trade.Side == "Buy" {
			side = proto.SIDE_BUY
		} else if trade.Side == "Sell" {
			side = proto.SIDE_SELL
		}

		var tickDirection proto.TICK_DIRECTION
		if trade.TickDirection == "MinusTick" {
			tickDirection = proto.TICK_DIRECTION_MINUS
		} else if trade.TickDirection == "PlusTick" {
			tickDirection = proto.TICK_DIRECTION_PLUS
		} else if trade.TickDirection == "ZeroMinusTick" {
			tickDirection = proto.TICK_DIRECTION_ZERO_MINUS
		} else if trade.TickDirection == "ZeroPlusTick" {
			tickDirection = proto.TICK_DIRECTION_ZERO_PLUS
		}

		//timestampTs, err := strconv.ParseInt(trade.Timestamp, 10, 64)
		//if err != nil {
		//	return nil, fmt.Errorf("could not parse Bitmex timestamp")
		//}

		tradeProto := &proto.Trade{
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Side:          side,
			Price:         fmt.Sprintf("%f", trade.Price),
			Quantity:      fmt.Sprintf("%v", trade.Size),
			TickDirection: tickDirection,
			Timestamp:     0,
		}

		resp := &proto.ExchangePublicTradeResponse{
			Exchange: proto.EXCHANGE_NAME_BITMEX,
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Trade: tradeProto,
		}

		return resp, nil
	}
}

package public

import (
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	binance "git.aping.dev/back-end/pkg/resource/internal/binance/public/future"
	bitmex "git.aping.dev/back-end/pkg/resource/internal/bitmex/public/perpetual"
	bybit "git.aping.dev/back-end/pkg/resource/internal/bybit/public/perpetual/inverse"
	"git.aping.dev/back-end/proto"
)

func (s *Service) Trade(
	msg *proto.ExchangePublicRequest,
	stream proto.ExchangePublicService_TradeServer,
) error {
	handler := prxy.NewGrpcHandler(stream)

	handler.SetClientIdentification(func(data prxy.ProtoBytes) (prxy.ClientKey, error) {

		msg := new(proto.ExchangePublicRequest)
		if err := data.UnmarshalTo(msg); err != nil {
			return prxy.ClientKeyUnspecified, err
		}

		switch msg.Exchange {
		case proto.EXCHANGE_NAME_BINANCE:
			return "BINANCE", nil
		case proto.EXCHANGE_NAME_BYBIT:
			return "BYBIT", nil
		case proto.EXCHANGE_NAME_BITMEX:
			return "BITMEX", nil
		}

		return prxy.ClientKeyUnspecified, nil

	})

	handler.RegisterClient("BINANCE", binance.ProxyTrade(stream.Context(), s.cfg))
	handler.RegisterClient("BYBIT", bybit.ProxyTrade(stream.Context(), s.cfg))
	handler.RegisterClient("BITMEX", bitmex.ProxyTrade(stream.Context(), s.cfg))

	return handler.HandleServerStreaming(msg)
}

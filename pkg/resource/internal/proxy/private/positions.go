package private

import (
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	binance "git.aping.dev/back-end/pkg/resource/internal/binance/private/future"
	bybit "git.aping.dev/back-end/pkg/resource/internal/bybit/private/perpetual/inverse"
	"git.aping.dev/back-end/proto"
)

func (s *Service) OpenPositions(
	msg *proto.ExchangePrivateRequest,
	stream proto.ExchangePrivateService_OpenPositionsServer,
) error {
	handler := prxy.NewGrpcHandler(stream)

	handler.SetClientIdentification(func(data prxy.ProtoBytes) (prxy.ClientKey, error) {

		msg := new(proto.ExchangePrivateRequest)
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

	handler.RegisterClient("BINANCE", binance.ProxyOpenPositions(stream.Context(), s.cfg))
	handler.RegisterClient("BYBIT", bybit.ProxyOpenPositions(stream.Context(), s.cfg))

	return handler.HandleServerStreaming(msg)
}

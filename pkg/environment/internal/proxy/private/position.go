package private

import (
	"context"

	"git.aping.dev/back-end/pkg/environment/internal/binance"
	"git.aping.dev/back-end/pkg/environment/internal/bybit"
	"git.aping.dev/back-end/proto"
)

func (s *Service) GetPositions(ctx context.Context, req *proto.ExchangeHTTPGetPositionsRequest) (*proto.ExchangeHTTPGetPositionsResponse, error) {
	var positions []*proto.Position

	switch req.Exchange {
	case proto.EXCHANGE_NAME_BINANCE:
		positionList, err := binance.HandlePositions(ctx, s.cfg)
		if err != nil {
			return nil, err
		}

		positions = positionList
	case proto.EXCHANGE_NAME_BYBIT:
		positionList, err := bybit.HandlePositions(ctx, s.cfg)
		if err != nil {
			return nil, err
		}

		positions = positionList
	}

	return &proto.ExchangeHTTPGetPositionsResponse{Positions: positions}, nil
}

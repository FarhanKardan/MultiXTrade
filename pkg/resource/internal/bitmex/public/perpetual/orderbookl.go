package perpetual

import (
	"fmt"

	"git.aping.dev/back-end/proto"
)

func (s *Service) OrderBookL10(
	req *proto.BitmexPublicPerpetualRequest,
	stream proto.BitmexPublicPerpetualService_OrderBookL10Server,
) error {
	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleOrderBookGrpcStream("orderBook10", stream, req.Symbol)
}

func (s *Service) OrderBookL25(
	req *proto.BitmexPublicPerpetualRequest,
	stream proto.BitmexPublicPerpetualService_OrderBookL25Server,
) error {
	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleOrderBookGrpcStream("orderBookL2_25", stream, req.Symbol)
}

func (s *Service) OrderBookL200(
	req *proto.BitmexPublicPerpetualRequest,
	stream proto.BitmexPublicPerpetualService_OrderBookL200Server,
) error {
	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleOrderBookGrpcStream("orderBookL2", stream, req.Symbol)
}

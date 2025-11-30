package inverse

import (
	"fmt"

	"git.aping.dev/back-end/proto"
)

func (s *Service) OrderBookL25(
	req *proto.BybitPublicInversePerpRequest,
	stream proto.BybitPublicInversePerpService_OrderBookL25Server,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleOrderbookGrpcStream("orderBookL2_25", stream, req.Symbol)
}

func (s *Service) OrderBookL200(
	req *proto.BybitPublicInversePerpRequest,
	stream proto.BybitPublicInversePerpService_OrderBookL200Server,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleOrderbookGrpcStream("orderBook_200.100ms", stream, req.Symbol)
}

package binance

import (
	"context"
	"encoding/json"
	"net/http"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
)

// PostBinanceFAPIV1OrderBidirectional PostBinanceV3Order bidirectional stream
func (s *Server) PostBinanceFAPIV1OrderBidirectional(stream proto.BinanceHTTPService_PostBinanceFAPIV1OrderBidirectionalServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return errors.Wrapf(err, "can't receive post order request")
		}

		creds, err := credentials.GetFromIncomingContext(stream.Context())
		if err != nil {
			return errors.Wrapf(err, "can't receive metadata from stream context")
		}

		resBytes, err := s.Request(http.MethodPost, FAPIV1Order, secTypeSigned, req, creds)
		if err != nil {
			return errors.Wrapf(err, "can't handle post order request")
		}

		res := &proto.PostBinanceFAPIV1OrderResponse{
			Status: 200,
		}

		var order *proto.FAPV1Order
		err = json.Unmarshal(resBytes, &order)
		if err != nil {
			return errors.Wrapf(err, "can't unmarshal post order json response")
		}

		res.Order = order

		if err := stream.Send(res); err != nil {
			return errors.Wrapf(err, "can't send post order response")
		}
	}
}

// PostBinanceFAPIV1Order PostBinanceV3Order unary call
func (s *Server) PostBinanceFAPIV1Order(ctx context.Context, req *proto.PostBinanceFAPIV1OrderRequest) (*proto.PostBinanceFAPIV1OrderResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from stream context")
	}

	resBytes, err := s.Request(http.MethodPost, FAPIV1Order, secTypeSigned, req, creds)
	if err != nil {
		return nil, errors.Wrapf(err, "can't handle post order request")
	}

	resp := &proto.PostBinanceFAPIV1OrderResponse{
		Status: 200,
	}

	var order *proto.FAPV1Order
	err = json.Unmarshal(resBytes, &order)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal post order json response")
	}

	resp.Order = order

	return resp, nil
}

func (s *Server) GetBinanceFAPIV1OpenOrders(ctx context.Context, req *proto.GetBinanceFAPV1OpenOrdersRequest) (*proto.GetBinanceFAPV1OpenOrdersResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from context")
	}

	resBytes, err := s.Request(http.MethodGet, FAPIV1OpenOrder, secTypeSigned, req, creds)
	if err != nil {
		return nil, errors.Wrapf(err, "can't handle get open order request")
	}

	res := &proto.GetBinanceFAPV1OpenOrdersResponse{}

	var openOrders []*proto.FAPV1Order
	err = json.Unmarshal(resBytes, &openOrders)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal get open order json response")
	}

	res.Orders = openOrders

	return res, nil
}

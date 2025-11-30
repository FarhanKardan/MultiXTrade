package bitmex

import (
	"context"
	"net/http"

	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/encoding/protojson"
)

// PostBitmexOrderBidirectional Handles bitmex PostOrder bidirectional stream
func (s *Server) PostBitmexOrderBidirectional(stream proto.BitmexHTTPService_PostBitmexOrderBidirectionalServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return errors.Wrapf(err, "can't receive post order request")
		}

		resBytes, err := s.Request(http.MethodPost, order, req)
		if err != nil {
			return errors.Wrapf(err, "can't handle post order request")
		}

		res := &proto.PostBitmexOrderResponse{}
		var o protojson.UnmarshalOptions
		o.AllowPartial = true
		o.DiscardUnknown = true
		err = o.Unmarshal(resBytes, res)
		if err != nil {
			return errors.Wrapf(err, "can't unmarshal post order json response")
		}

		if err := stream.Send(res); err != nil {
			return errors.Wrapf(err, "can't send post order response")
		}
	}
}

// PostBitmexOrder Handles bitmex PostOrder unary call
func (s *Server) PostBitmexOrder(ctx context.Context, req *proto.PostBitmexOrderRequest) (*proto.PostBitmexOrderResponse, error) {
	resBytes, err := s.Request(http.MethodPost, order, req)
	if err != nil {
		return nil, errors.Wrapf(err, "can't handle post order request")
	}

	resp := &proto.PostBitmexOrderResponse{}
	var o protojson.UnmarshalOptions
	o.AllowPartial = true
	o.DiscardUnknown = true
	err = o.Unmarshal(resBytes, resp)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal post order json response")
	}

	return resp, nil
}

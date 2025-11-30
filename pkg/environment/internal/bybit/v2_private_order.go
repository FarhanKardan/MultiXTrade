package bybit

import (
	"context"
	"fmt"
	"net/http"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/encoding/protojson"
)

// PostBybitV2PrivateOrderBidirectional handles bidirectional stream
func (s *Server) PostBybitV2PrivateOrderBidirectional(stream proto.BybitHTTPService_PostBybitV2PrivateOrderBidirectionalServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return errors.Wrapf(err, "can't receive post order request")
		}
		creds, err := credentials.GetFromIncomingContext(stream.Context())
		if err != nil {
			return errors.Wrapf(err, "can't receive metadata from stream context")
		}
		resBytes, err := s.Request(http.MethodPost, privateOrderCreate, req, creds)
		if err != nil {
			fmt.Println(err)
			return errors.Wrapf(err, "can't handle post order request")
		}

		res := &proto.PostBybitV2PrivateOrderResponse{}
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

// PostBybitV2PrivateOrder handles unary call
func (s *Server) PostBybitV2PrivateOrder(ctx context.Context, req *proto.PostBybitV2PrivateOrderRequest) (*proto.PostBybitV2PrivateOrderResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from stream context")
	}
	resBytes, err := s.Request(http.MethodPost, privateOrderCreate, req, creds)
	if err != nil {
		fmt.Println(err)
		return nil, errors.Wrapf(err, "can't handle post order request")
	}

	resp := &proto.PostBybitV2PrivateOrderResponse{}
	var o protojson.UnmarshalOptions
	o.AllowPartial = true
	o.DiscardUnknown = true
	err = o.Unmarshal(resBytes, resp)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal post order json response")
	}

	return resp, nil
}

// GetBybitV2PrivateOrderList handles unary connection
func (s *Server) GetBybitV2PrivateOrderList(ctx context.Context, req *proto.GetBybitV2PrivateOrderListRequest) (*proto.GetBybitV2PrivateOrderListResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from context")
	}
	resBytes, err := s.Request(http.MethodGet, privateOrderList, req, creds)
	if err != nil {
		fmt.Println(err)
		return nil, errors.Wrapf(err, "can't handle get order request")
	}

	res := &proto.GetBybitV2PrivateOrderListResponse{}
	var o protojson.UnmarshalOptions
	o.AllowPartial = true
	o.DiscardUnknown = true
	err = o.Unmarshal(resBytes, res)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal get order json response")
	}

	return res, nil
}

func (s *Server) GetBybitV2PrivateOrder(ctx context.Context, req *proto.GetBybitV2PrivateOrderRequest) (*proto.GetBybitV2PrivateOrderResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from context")
	}
	resBytes, err := s.Request(http.MethodGet, privateOrder, req, creds)
	if err != nil {
		fmt.Println(err)
		return nil, errors.Wrapf(err, "can't handle get order request")
	}

	res := &proto.GetBybitV2PrivateOrderResponse{}
	var o protojson.UnmarshalOptions
	o.AllowPartial = true
	o.DiscardUnknown = true
	err = o.Unmarshal(resBytes, res)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal get order json response")
	}

	return res, nil
}

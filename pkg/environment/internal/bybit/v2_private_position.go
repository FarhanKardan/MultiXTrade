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

// GetBybitV2PrivatePositionList handles unary connection
func (s *Server) GetBybitV2PrivatePositionList(ctx context.Context, req *proto.GetBybitV2PrivatePositionListRequest) (*proto.GetBybitV2PrivatePositionListResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from context")
	}
	resBytes, err := s.Request(http.MethodGet, privatePositionList, req, creds)
	if err != nil {
		fmt.Println(err)
		return nil, errors.Wrapf(err, "can't handle get position request")
	}

	res := &proto.GetBybitV2PrivatePositionListResponse{}

	var o protojson.UnmarshalOptions
	o.AllowPartial = true
	o.DiscardUnknown = true
	err = o.Unmarshal(resBytes, res)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal get position json response")
	}

	return res, nil
}

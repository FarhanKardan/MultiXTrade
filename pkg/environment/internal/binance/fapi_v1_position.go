package binance

import (
	"context"
	"encoding/json"
	"net/http"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
)

// GetBinanceFAPIV1Positions PostBinanceV3Order bidirectional stream
func (s *Server) GetBinanceFAPIV1Positions(ctx context.Context, req *proto.GetBinanceFAPIV1PositionRequest) (*proto.GetBinanceFAPIV1PositionResponse, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "can't receive metadata from context")
	}

	resBytes, err := s.Request(http.MethodGet, FAPIV1Position, secTypeSigned, req, creds)
	if err != nil {
		return nil, errors.Wrapf(err, "can't handle get position request")
	}

	res := &proto.GetBinanceFAPIV1PositionResponse{}

	var models []*proto.FAPV1Position
	err = json.Unmarshal(resBytes, &models)
	if err != nil {
		return nil, errors.Wrapf(err, "can't unmarshal get position json response")
	}

	res.Positions = models

	return res, nil
}

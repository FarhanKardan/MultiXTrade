// Package binance Implements Binance V3 API
// https://binance-docs.github.io/apidocs/spot/en/
package binance

import (
	"context"
	"net/http"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	BUY  = "Buy"
	SELL = "Sell"

	LIMIT  = "LIMIT"
	MARKET = "MARKET"

	GTC = "GTC"
	IOC = "IOC"
	FOK = "FOK"
	POC = "POC"

	NEW             = "NEW"
	CANCELED        = "CANCELED"
	REJECTED        = "REJECTED"
	FILLED          = "FILLED"
	PartiallyFilled = "PARTIALLY_FILLED"
)

type Server struct {
	ctx    context.Context
	client Client
	proto.UnimplementedBinanceHTTPServiceServer
}

// NewServer new binance server , gets api key and secret from incoming context
func NewServer(ctx context.Context) (*Server, error) {
	client := *NewClient()
	st, err := client.NewServerTimeService().Do(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "can't sync time with binance server")
	}
	lt := time.Now().UnixNano() / int64(time.Millisecond)
	client.TimeOffset = lt - st
	client.Debug = false
	return &Server{ctx: ctx, client: client}, nil
}

func (s *Server) Request(method, uri string, st secType, pbreq protoreflect.ProtoMessage, creds *credentials.UserCredentials) ([]byte, error) {
	params := make(map[string]interface{})
	pbreq.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if v.String() != "" {
			params[fd.TextName()] = v.String()
		}
		return true
	})

	r := &request{
		method:    method,
		endpoint:  uri,
		secType:   st,
		APIKey:    creds.APIKey,
		SecretKey: creds.APISecret,
	}

	if method == http.MethodPost {
		r.setFormParams(params)
	} else if method == http.MethodGet {
		r.setParams(params)
	}

	data, err := s.client.callAPI(s.ctx, r)
	if err != nil {
		return []byte{}, err
	}

	return data, nil
}

// FAPIV1Order Endpoints
const (
	FAPIV1Order     = "/fapi/v1/order"
	FAPIV1OpenOrder = "/fapi/v1/openOrders"
	FAPIV1Position  = "/fapi/v2/positionRisk"
)

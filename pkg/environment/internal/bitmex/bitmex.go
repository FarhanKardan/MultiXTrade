// Package bitmex Implements Api
// https://www.bitmex.com/app/apiOverview
package bitmex

import (
	"context"
	"log"
	"strconv"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Server struct {
	ctx    context.Context
	client Client
	proto.UnimplementedBitmexHTTPServiceServer
}

// NewServer new bitmex server , gets api key and secret from incoming context
func NewServer(ctx context.Context) (*Server, error) {
	creds, err := credentials.GetFromIncomingContext(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "can't get credentials from context")
	}
	return &Server{ctx: ctx, client: *NewClient(BitmexHost, BitmexAPIV1).Auth(creds.APIKey, creds.APISecret)}, nil
}

// Request a new http request with server rest client
func (s *Server) Request(method, uri string, pbreq protoreflect.ProtoMessage) ([]byte, error) {
	// Create an http request from proto message
	req, body, err := Request(s.client, method, uri, pbreq)
	if err != nil {
		return nil, errors.Wrap(err, "can't create http request")
	}
	// Handle authorization, Skip if authorization not required
	// https://www.bitmex.com/app/restAPI#Authentication
	if s.client.Secret != "" && s.client.Key != "" {
		log.Printf("INFO - Authorizing via API key")
		exp := strconv.FormatInt(time.Now().Add(time.Minute).Unix(), 10)
		msg := method + req.URL.Path + uri + exp + string(body)
		si, err := SignHmac(s.client.Secret, msg)
		if err != nil {
			return nil, errors.Wrap(err, "can't generate signature")
		}
		req.Header.Set("api-signature", si)
		req.Header.Set("api-key", s.client.Key)
		req.Header.Set("api-expires", exp)
	}
	// Fire the request
	resp, err := Do(req)
	if err != nil {
		return nil, errors.Wrap(err, "can't do request")
	}
	// Check the validity of response and ratelimit headers
	// https://www.bitmex.com/app/restAPI#Limits
	if err := Check(resp, remaining, reset); err != nil {
		return nil, errors.Wrap(err, "response error")
	}
	// Scan and return response body
	return Scan(resp.Body)
}

// Exchange url
const (
	BitmexHost        = "www.bitmex.com"
	BitmexHostTestnet = "testnet.bitmex.com"
	BitmexAPIV1       = "/api/v1/"
)

// Endpoints
const (
	order = "order"
)

// Ratelimit headers
const (
	remaining = "x-ratelimit-remaining"
	reset     = "x-ratelimit-reset"
)

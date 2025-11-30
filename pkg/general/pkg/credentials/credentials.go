package credentials

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/metadata"
)

type UserCredentials struct {
	APIKey    string
	APISecret string
}

func GetFromIncomingContext(ctx context.Context) (*UserCredentials, error) {

	headers, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, errors.New("could not get metadatas from context")
	}

	apiKey := headers.Get("api-key")
	if len(apiKey) == 0 {
		return nil, errors.New("api-key is required")
	}

	apiSecret := headers.Get("api-secret")
	if len(apiSecret) == 0 {
		return nil, errors.New("api-secret is required")
	}

	if apiKey[0] == "" {
		return nil, errors.New("api-key is empty")
	}

	if apiSecret[0] == "" {
		return nil, errors.New("api-secret is empty")
	}

	return &UserCredentials{
		APIKey:    apiKey[0],
		APISecret: apiSecret[0],
	}, nil
}

func CopyContext(ctx context.Context) (context.Context, error) {

	// forwarding headers from incoming context to outgoing context
	// incoming is proxy client, outgoing is binance client in this case
	headers, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, fmt.Errorf("could not get headers")
	}

	return metadata.NewOutgoingContext(ctx, headers), nil
}

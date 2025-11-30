package inverse

import (
	"context"
	"fmt"

	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
)

type Service struct {
	ctx context.Context
	cfg *config.ConfMap
	proto.UnimplementedBybitPrivateInversePerpServiceServer
}

func stringToPair(pair string) *proto.Pair {
	return &proto.Pair{
		Symbol:    fmt.Sprintf("%s-%s", pair[0:3], pair[3:]),
		Delimiter: "-",
	}
}

func NewService(ctx context.Context, cfg *config.ConfMap) *Service {
	return &Service{ctx: ctx, cfg: cfg}
}

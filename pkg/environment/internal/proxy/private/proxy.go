package private

import (
	"git.aping.dev/back-end/pkg/environment/pkg/config"
	"git.aping.dev/back-end/proto"
)

type Service struct {
	cfg *config.ConfMap
	proto.UnimplementedExchangeHTTPServiceServer
}

func NewService(cfg *config.ConfMap) *Service {
	return &Service{cfg: cfg}
}

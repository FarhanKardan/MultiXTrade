package public

import (
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
)

type Service struct {
	cfg *config.ConfMap
	proto.UnimplementedExchangePublicServiceServer
}

func NewService(cfg *config.ConfMap) *Service {
	return &Service{cfg: cfg}
}

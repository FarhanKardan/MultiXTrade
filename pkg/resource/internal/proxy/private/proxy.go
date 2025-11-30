package private

import (
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
)

type Service struct {
	cfg *config.ConfMap
	proto.UnimplementedExchangePrivateServiceServer
}

func NewService(cfg *config.ConfMap) *Service {
	return &Service{cfg: cfg}
}

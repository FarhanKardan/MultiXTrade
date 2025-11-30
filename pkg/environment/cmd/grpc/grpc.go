package grpc

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	"git.aping.dev/back-end/pkg/environment/internal/proxy/private"
	"google.golang.org/grpc/keepalive"

	"git.aping.dev/back-end/pkg/environment/internal/bybit"

	"git.aping.dev/back-end/pkg/environment/internal/binance"
	"git.aping.dev/back-end/pkg/environment/pkg/config"
	"git.aping.dev/back-end/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func NewServer(cfg *config.ConfMap, host *string, port *int) {
	listener, err := net.Listen("tcp", fmt.Sprintf("%s:%d", *host, *port))
	if err != nil {
		log.Fatal(fmt.Errorf("could not create tcp listener: %v", err))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	kaParams := keepalive.ServerParameters{
		Time:    10 * time.Second,
		Timeout: 5 * time.Second}

	enforcement := keepalive.EnforcementPolicy{
		MinTime:             3 * time.Second,
		PermitWithoutStream: true,
	}

	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(kaParams),
		grpc.KeepaliveEnforcementPolicy(enforcement),
	}

	server := grpc.NewServer(opts...)

	// Creating binance gRPC service
	binanceServer, err := binance.NewServer(ctx)
	if err != nil {
		log.Fatalf("could not register binance gRPC REASON [%v]", err)
	}

	// Creating bybit gRPC service
	bybitServer, err := bybit.NewServer(ctx)
	if err != nil {
		log.Fatalf("could not register bybit gRPC REASON [%v]", err)
	}

	proto.RegisterBinanceHTTPServiceServer(server, binanceServer)
	proto.RegisterBybitHTTPServiceServer(server, bybitServer)
	proto.RegisterExchangeHTTPServiceServer(server, private.NewService(cfg))

	reflection.Register(server)

	log.Println(fmt.Sprintf("Server running in tcp:%s:%d", *host, *port))
	if err := server.Serve(listener); err != nil {
		log.Fatal(fmt.Errorf("could not serve grpc.tcp.listener :%v", err))
	}

}

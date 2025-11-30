package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	"google.golang.org/grpc/keepalive"

	publicBinance "git.aping.dev/back-end/pkg/resource/internal/binance/public/future"
	publicBitmex "git.aping.dev/back-end/pkg/resource/internal/bitmex/public/perpetual"
	publicBybit "git.aping.dev/back-end/pkg/resource/internal/bybit/public/perpetual/inverse"

	privateBinance "git.aping.dev/back-end/pkg/resource/internal/binance/private/future"
	privateBybit "git.aping.dev/back-end/pkg/resource/internal/bybit/private/perpetual/inverse"

	privateProxy "git.aping.dev/back-end/pkg/resource/internal/proxy/private"
	publicProxy "git.aping.dev/back-end/pkg/resource/internal/proxy/public"

	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {

	log.SetFlags(log.Lshortfile)

	configFilePath := flag.String("config", "pkg/resource/configs/config.yml", "configuration file path in yaml format")
	host := flag.String("host", "0.0.0.0", "grpc server host listener")
	port := flag.Uint("port", 50052, "grpc server port listener")
	flag.Parse()

	cfg, err := config.Loadfile(*configFilePath)
	if nil != err {
		log.Fatalf("could not load configurations: %s", err.Error())
	}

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

	// Register binance services
	proto.RegisterBinancePublicFutureServiceServer(server, publicBinance.NewService(ctx))
	proto.RegisterBinancePrivateFutureServiceServer(server, privateBinance.NewService(ctx, cfg))

	// Register bybit services
	proto.RegisterBybitPublicInversePerpServiceServer(server, publicBybit.NewService(ctx))
	proto.RegisterBybitPrivateInversePerpServiceServer(server, privateBybit.NewService(ctx, cfg))

	// Register bitmex services
	proto.RegisterBitmexPublicPerpetualServiceServer(server, publicBitmex.NewService(ctx))

	// Register proxy services
	proto.RegisterExchangePrivateServiceServer(server, privateProxy.NewService(cfg))
	proto.RegisterExchangePublicServiceServer(server, publicProxy.NewService(cfg))

	reflection.Register(server)

	log.Println(fmt.Sprintf("Server running in tcp:%s:%d", *host, *port))
	if err := server.Serve(listener); err != nil {
		log.Fatal(fmt.Errorf("could not serve grpc.tcp.listener: %v", err))
	}
}

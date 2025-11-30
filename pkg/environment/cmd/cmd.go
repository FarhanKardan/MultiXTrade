package main

import (
	"flag"
	"fmt"
	"log"

	"git.aping.dev/back-end/pkg/environment/cmd/grpc"
	"git.aping.dev/back-end/pkg/environment/pkg/config"
)

func main() {

	log.SetFlags(log.Ltime | log.Lshortfile)

	configFile := flag.String("config-file", "pkg/environment/configs/config.yml", "Server config file")

	grpcHost := flag.String("grpc-host", "0.0.0.0", "Grpc server host listener")
	grpcPort := flag.Int("grpc-port", 50051, "Grpc server port listener")

	flag.Parse()

	cfg, err := config.Loadfile(*configFile)
	if err != nil {
		fmt.Println(err)
		log.Fatalf("Could not load config file. REASON [%v]", err)
	}

	grpc.NewServer(cfg, grpcHost, grpcPort)
}

package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"

	"git.aping.dev/back-end/pkg/general/pkg/config"
)

func main() {

	host := flag.String("host", "0.0.0.0", "Server hostname")
	port := flag.Int("port", 8080, "Server port")
	configFile := flag.String("config-file", "config.yml", "Server config file")
	flag.Parse()

	cfg, err := config.Loadfile(*configFile)
	if err != nil {
		log.Fatalf("Could not load config file. REASON [%v]", err)
	}

	http.HandleFunc("/", HelloServer(cfg))

	fmt.Printf("Server is up and running on http://%s:%d\n", *host, *port)
	if err := http.ListenAndServe(fmt.Sprintf("%s:%d", *host, *port), nil); err != nil {
		log.Fatalf("Could not listen and serve. REASON [%v]", err)
	}
}

func HelloServer(cfg *config.ConfMap) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := fmt.Fprintf(w, "Environment: %s Hello from new-back-end, %s!", cfg.Environment, r.URL.Path[1:])
		if err != nil {
			return
		}
	})
}

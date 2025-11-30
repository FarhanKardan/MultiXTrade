package http

import (
	"fmt"
	"time"

	connectionmanager "git.aping.dev/back-end/pkg/resource/pkg/connection_manager"
	"github.com/fasthttp/router"
	"github.com/valyala/fasthttp"
)

func buildSpawnConnectionHandler(spawnConnection func() (string, error)) func(ctx *fasthttp.RequestCtx) {
	return func(ctx *fasthttp.RequestCtx) {
		connID, err := spawnConnection()
		ctx.SetContentType("text/plain; charset=utf8")
		if nil != err {
			fmt.Fprintf(ctx, "failed spawning a new connection: %s", err.Error())
			return
		}
		fmt.Fprintf(ctx, "spawned connection ID: %s", connID)
	}
}

func buildCloseConnectionsHandler(closeConnections func() error) func(ctx *fasthttp.RequestCtx) {
	return func(ctx *fasthttp.RequestCtx) {
		err := closeConnections()
		if nil != err {
			fmt.Fprintf(ctx, "failed closing connections: %s", err.Error())
			return
		}
		fmt.Fprint(ctx, "all connections have been successfully closed")
	}
}

func buildCloseConnectionHandler(closeConnectionByID func(string) error) func(ctx *fasthttp.RequestCtx) {
	return func(ctx *fasthttp.RequestCtx) {
		connID := fmt.Sprintf("%s", ctx.UserValue("connectionID"))
		err := closeConnectionByID(connID)
		if nil != err {
			fmt.Fprintf(ctx, "failed closing specified connection: %s", err.Error())
			return
		}
		fmt.Fprintf(ctx, "connection '%s' has been closed", connID)
	}
}

func buildRouter(cm *connectionmanager.Connman) (r *router.Router) {
	r = router.New()
	r.POST("/connections", buildSpawnConnectionHandler(cm.SpawnConnection))
	r.POST("/connections/close-all", buildCloseConnectionsHandler(cm.CloseConnections))
	r.POST("/connections/{connectionID}/close", buildCloseConnectionHandler(cm.CloseConnectionByID))

	return
}

// ConnmanHTTP represents the http commander meta-parameter holder.
type ConnmanHTTP struct {
	server     *fasthttp.Server
	listenAddr string
}

// Start starts http commander server and listens at the specified address.
func (cmh *ConnmanHTTP) Start() error {
	return cmh.server.ListenAndServe(cmh.listenAddr)
}

// Stop stops the http server.
func (cmh *ConnmanHTTP) Stop() error {
	return cmh.server.Shutdown()
}

// InitConnectionManagerHTTP initializes a new http commander instance
// ready to start listening for http request.
func InitConnectionManagerHTTP(listenAddr string, cm *connectionmanager.Connman) ConnmanHTTP {
	server := &fasthttp.Server{
		Handler: buildRouter(cm).Handler,
		// Every response will contain 'Server: My super server' header.
		Name:            "The Super Connman Server",
		ReadTimeout:     5 * time.Second,
		IdleTimeout:     5 * time.Second,
		CloseOnShutdown: true,
	}

	return ConnmanHTTP{
		server:     server,
		listenAddr: listenAddr,
	}
}

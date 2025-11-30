package proxy

import (
	"context"
	"net"

	"github.com/gobwas/ws/wsutil"
	pb "google.golang.org/protobuf/proto"
)

type WebsocketStream struct {
	ctx  context.Context
	conn net.Conn
}

func NewWebsocketHandler(conn net.Conn) *Handler {
	return &Handler{
		Proxy:   NewWebsocketStream(conn),
		errChan: make(chan error),
		Clients: make(map[interface{}]*ClientRegistration),
	}
}

func NewWebsocketStream(conn net.Conn) *WebsocketStream {
	return &WebsocketStream{
		ctx:  context.Background(),
		conn: conn,
	}
}

func (s *WebsocketStream) Context() context.Context {
	return s.ctx
}

func (s *WebsocketStream) RecvMsg(msg interface{}) error {

	data, err := wsutil.ReadClientBinary(s.conn)
	if err != nil {
		return err
	}

	return pb.Unmarshal(data, msg.(pb.Message))
}

func (s *WebsocketStream) SendMsg(msg interface{}) error {

	data, err := NewProtoBytes(msg.(pb.Message))
	if err != nil {
		return err
	}

	return wsutil.WriteServerBinary(s.conn, data)
}

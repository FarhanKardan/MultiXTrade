package proxy

import (
	"context"

	"google.golang.org/grpc"
	pb "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	ClientKeyUnspecified ClientKey = "CLIENT_KEY_UNSPECIFIED"
	DefaultClientKey     ClientKey = "CLIENT_KEY_DEFAULT"
)

type HandlerConn interface {
	Context() context.Context
	SendMsg(m interface{}) error
	RecvMsg(m interface{}) error
}

type (
	ClientKey            string
	Client               func(h *Handler) (grpc.ClientStream, error)
	ClientIdentification func(msg ProtoBytes) (ClientKey, error)
)

type (
	ProtoBytes         []byte
	InputOutputWrapper func(msg ProtoBytes) (pb.Message, error)
)

type (
	Handler struct {
		Proxy                HandlerConn
		errChan              chan error
		Clients              map[interface{}]*ClientRegistration
		ClientIdentification ClientIdentification
	}
	ClientRegistration struct {
		Client        Client
		PreWrapper    InputOutputWrapper
		InputWrapper  InputOutputWrapper
		OutputWrapper InputOutputWrapper
	}
)

func NoWrapper() InputOutputWrapper {
	return func(msg ProtoBytes) (pb.Message, error) {
		event := new(structpb.Struct)
		if err := msg.UnmarshalTo(event); err != nil {
			return nil, err
		}
		return event, nil
	}
}

func NewProtoBytes(msg pb.Message) (ProtoBytes, error) {
	data, err := pb.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (b ProtoBytes) UnmarshalTo(to pb.Message) error {
	return pb.Unmarshal(b, to)
}

func (h *Handler) WithSingleClient(r *ClientRegistration) *Handler {
	h.Clients[DefaultClientKey] = r
	return h
}

func (h *Handler) RegisterClient(s ClientKey, r *ClientRegistration) *Handler {
	h.Clients[s] = r
	return h
}

func (h *Handler) SetClientIdentification(c ClientIdentification) *Handler {
	h.ClientIdentification = c
	return h
}

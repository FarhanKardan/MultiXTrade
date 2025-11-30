package proxy

import (
	"context"
	"fmt"
	"io"
	"reflect"

	"google.golang.org/grpc"
	pb "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func NewGrpcHandler(stream grpc.ServerStream) *Handler {
	return &Handler{
		Proxy:   stream,
		errChan: make(chan error),
		Clients: make(map[interface{}]*ClientRegistration),
	}
}

func (h *Handler) HandleServerStreaming(msg pb.Message) error {
	if len(h.Clients) == 0 {
		return fmt.Errorf("atleast a client is required for proxy")
	}

	msgBytes, err := NewProtoBytes(msg)
	if err != nil {
		return err
	}

	c, err := h.getClient(msgBytes)
	if err != nil {
		return err
	}

	client, err := c.Client(h)
	if err != nil {
		fmt.Println(err)
		return err
	}

	if c.InputWrapper == nil {
		return fmt.Errorf("InputWrapper is required")
	}

	in, err := c.InputWrapper(msgBytes)
	if err != nil {
		fmt.Println(err)
		return err
	}

	// sending the server streaming request to client
	if err := client.SendMsg(in); err != nil {
		fmt.Println(err)
		return err
	}

	pre, err := c.PreWrapper(msgBytes)
	if err != nil {
		return err
	}

	if pre != nil {
		// sending the server streaming request to client
		if err := h.Proxy.SendMsg(pre); err != nil {
			fmt.Println(err)
			return err
		}
	}

	// Handle client events
	for {
		msg := new(structpb.ListValue)
		if err := client.RecvMsg(msg); err != nil {
			fmt.Println(err)
			return err
		}

		msgBytes, err := NewProtoBytes(msg)
		if err != nil {
			fmt.Println(err)
			return err
		}

		if c.OutputWrapper == nil {
			return fmt.Errorf("OutputWrapper is required")
		}

		out, err := c.OutputWrapper(msgBytes)
		if err != nil {
			fmt.Println("output wrapper error: ", err)
			return err
		}

		if err := h.Proxy.SendMsg(out); err != nil {
			return err
		}

	}

}

// HandleBiDirectional handle bi-directional client events
func (h *Handler) HandleBiDirectional() error {

	if len(h.Clients) == 0 {
		return fmt.Errorf("atleast 1 client is required for proxy")
	}

	errChan := make(chan error)

	// Listen on proxy events
	go func() {
		for {
			// Input coming from proxy
			msg := new(structpb.ListValue)
			if err := h.Proxy.RecvMsg(msg); err != nil {
				if err == io.EOF {
					fmt.Println("EOF")
				}
				errChan <- err
				return
			}

			msgBytes, err := NewProtoBytes(msg)
			if err != nil {
				errChan <- err
				return
			}

			c, err := h.getClient(msgBytes)
			if err != nil {
				errChan <- err
				return
			}

			clientStream, err := c.Client(h)
			if err != nil {
				errChan <- err
				return
			}

			go h.HandleClientEvents(c, clientStream, errChan)

			if c.InputWrapper == nil {
				errChan <- fmt.Errorf("InputWrapper is required")
				return
			}

			in, err := c.InputWrapper(msgBytes)
			if err != nil {
				fmt.Println("error in c.InputWrapper(msgBytes)", err)
				errChan <- err
				return
			}

			if err := clientStream.SendMsg(in); err != nil {
				fmt.Println("error in clientStream.SendMsg(in)", err)
				errChan <- err
				return
			}
		}
	}()

	return <-errChan
}

func (h *Handler) HandleClientEvents(c *ClientRegistration, client grpc.ClientStream, errChan chan error) {
	// Listening on client's events
	for {
		msg := new(structpb.Struct)
		if err := client.RecvMsg(msg); err != nil {
			fmt.Println("error in recv: ", err)
			return
		}

		msgBytes, err := NewProtoBytes(msg)
		if err != nil {
			fmt.Println("error in NewProtoBytes: ", err)
			errChan <- err
			return
		}

		if c.OutputWrapper == nil {
			fmt.Println("OutputWrapper is required")
			errChan <- fmt.Errorf("OutputWrapper is required")
			return
		}

		out, err := c.OutputWrapper(msgBytes)
		if err != nil {
			fmt.Println("error in OutputWrapper: ", err)
			errChan <- err
			return
		}

		if err := h.Proxy.SendMsg(out); err != nil {
			fmt.Println("error in h.Proxy.SendMsg", err)
			errChan <- err
			return
		}
	}
}

func (h *Handler) getClient(msg ProtoBytes) (*ClientRegistration, error) {

	var (
		ok bool
		c  *ClientRegistration
	)

	if len(h.Clients) == 1 {

		keys := reflect.ValueOf(h.Clients).MapKeys()
		clientKey := ClientKey(keys[0].Elem().String())

		c, ok = h.Clients[clientKey]
		if !ok {
			return nil, fmt.Errorf("could not find [%s] client from registered clients", clientKey)
		}

	} else {
		if h.ClientIdentification == nil {
			return nil, fmt.Errorf("ClientIdentification is required when multiple clients are registered")
		}

		clientKey, err := h.ClientIdentification(msg)
		if err != nil {
			return nil, err
		}

		c, ok = h.Clients[clientKey]
		if !ok {
			return nil, fmt.Errorf("could not find [%s] client", clientKey)
		}

	}

	if c.Client == nil {
		return nil, fmt.Errorf("ClientRegistration.Client is nil")
	}

	return c, nil
}

func NewGrpcStreamClient(target, service, call string, bi bool) Client {
	return NewGrpcStreamClientContext(context.Background(), target, service, call, bi)
}

func NewGrpcStreamClientContext(ctx context.Context, target, service, call string, bi bool) Client {
	return func(h *Handler) (grpc.ClientStream, error) {

		conn, err := grpc.Dial(target, grpc.WithInsecure())
		if err != nil {
			return nil, fmt.Errorf("could not dialing grpc.server: %v", err)
		}

		desc := &grpc.StreamDesc{
			StreamName:    call,
			ServerStreams: true,
			ClientStreams: bi,
		}

		client, err := conn.NewStream(ctx, desc, fmt.Sprintf("/%s/%s", service, call))
		if err != nil {
			fmt.Println("error in initializing client, ", err)
			return nil, err
		}

		return client, nil
	}
}

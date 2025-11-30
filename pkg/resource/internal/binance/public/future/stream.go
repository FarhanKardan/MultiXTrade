package future

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

// EventStream represents the user private data stream publishing the Open Position event.
type EventStream struct {
	conn      net.Conn
	ReadEvent <-chan []byte
	ReadError <-chan error
}

func (stream EventStream) Subscribe(params []string) error {

	subscribePayload := BinancePublicSubscriberEvent{
		Method: "SUBSCRIBE",
		Params: params,
		ID:     1,
	}

	subscribe, err := json.Marshal(subscribePayload)
	if err != nil {
		return err
	}

	log.Println(string(subscribe))

	return wsutil.WriteClientText(stream.conn, subscribe)
}

func (stream *EventStream) UnderlyingConn() net.Conn {
	return stream.conn
}

// Close can be used to close the underlying connection to the exchange, and cleans up the resources acquired by the stream.
func (stream *EventStream) Close() error {
	return stream.conn.Close()
}

type BinancePublicSubscriberEvent struct {
	ID     uint8    `json:"id"`
	Method string   `json:"method"`
	Params []string `json:"params"`
}

func CreateStream(streamName string) (*EventStream, error) {

	dialer := ws.Dialer{
		Protocols:       ws.DefaultDialer.Protocols,
		Timeout:         time.Duration(15 * time.Second),
		OnStatusError:   ws.DefaultDialer.OnStatusError,
		TLSConfig:       ws.DefaultDialer.TLSConfig,
		WriteBufferSize: ws.DefaultDialer.WriteBufferSize,
		ReadBufferSize:  ws.DefaultDialer.ReadBufferSize,
		Header:          ws.DefaultDialer.Header,
		OnHeader:        ws.DefaultDialer.OnHeader,
		NetDial:         ws.DefaultDialer.NetDial,
		Extensions:      ws.DefaultDialer.Extensions,
		TLSClient:       ws.DefaultDialer.TLSClient,
		WrapConn:        ws.DefaultDialer.WrapConn,
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	url := fmt.Sprintf("wss://fstream.binance.com/stream?streams=%s", streamName)
	conn, _, _, err := dialer.Dial(ctx, url)
	if nil != err {
		return nil, err
	}

	log.Println(url)

	errChan := make(chan error)
	eventChan := make(chan []byte)

	out := EventStream{
		conn:      conn,
		ReadEvent: eventChan,
		ReadError: errChan,
	}

	go func() {

		defer func() {
			if err := conn.Close(); nil != err {
				errChan <- err
			}
		}()

		for {

			payload, op, err := wsutil.ReadServerData(conn)
			if err != nil {
				errChan <- err
				return
			}

			if op == ws.OpClose {
				out.Close()
				return
			}

			eventChan <- payload

		}

	}()

	return &out, nil
}

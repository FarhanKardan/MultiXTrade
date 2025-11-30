package future

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
)

// BalanceAndPositionUpdatePayload represents payload of the "outboundAccountPosition" event
type BalanceAndPositionUpdatePayload struct {
	EventType       string                        `json:"e"`
	EventTime       int64                         `json:"E"`
	TransactionTime int64                         `json:"T"`
	UpdateData      *BalanceAndPositionUpdateData `json:"a"`
}

type BalanceAndPositionUpdateData struct {
	EventReasonType string           `json:"m"`
	Position        []*PositionEvent `json:"P"`
	Balance         []*BalanceEvent  `json:"B"`
}

type BalanceEvent struct {
	Asset              string `json:"s,omitempty"`
	WalletBalance      string `json:"wb,omitempty"`
	CrossWalletBalance string `json:"cw,omitempty"`
	BalanceChange      string `json:"bc,omitempty"`
}

type PositionEvent struct {
	Symbol             string `json:"s"`
	PositionAmount     string `json:"pa"`
	EntryPrice         string `json:"ep"`
	AccumulateRealized string `json:"cr"`
	UnrealizedPnL      string `json:"up"`
	MarginType         string `json:"mt"`
	IsolatedWallet     string `json:"iw"`
	PositionSide       string `json:"ps"`
}

func parseOpenPositionEventPayload(payload []byte) (*BalanceAndPositionUpdatePayload, error) {
	e := new(BalanceAndPositionUpdatePayload)
	if err := json.Unmarshal(payload, e); err != nil {
		return nil, err
	}
	return e, nil
}

// OpenPositionEventStream represents the user private data stream publishing the Open Position event.
type OpenPositionEventStream struct {
	connection          net.Conn
	stopKeepAliveTicker chan<- bool
	ReadEvent           <-chan *BalanceAndPositionUpdatePayload
	ReadError           <-chan error
}

// Close can be used to close the underlying connection to the exchange, and cleans up the resources acquired by the stream.
func (stream *OpenPositionEventStream) Close() error {
	stream.stopKeepAliveTicker <- true
	return stream.connection.Close()
}

// CreateAccountUpdateStream creates a WebSocket connection to Binance Future market and returns a channel that sends "Open Position" events from user private data stream. Any error that is occurred during the streaming process, will be sent via returned error channel. If an error occurs before starting the streaming process error will be returned immediately and in this case, output and error returned channels will be nil.
func CreateAccountUpdateStream(apiKey string) (*OpenPositionEventStream, error) {

	listenKey, err := createListenKey(apiKey)
	if nil != err {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, fmt.Sprintf("wss://fstream.binance.com/ws/%s", listenKey), nil)
	if nil != err {
		return nil, err
	}

	errChan := make(chan error)
	eventChan := make(chan *BalanceAndPositionUpdatePayload)
	ticker := time.NewTicker(time.Minute * 30)
	stopTicker := make(chan bool)

	out := OpenPositionEventStream{
		stopKeepAliveTicker: stopTicker,
		connection:          conn.UnderlyingConn(),
		ReadEvent:           eventChan,
		ReadError:           errChan,
	}

	go func() {
		for {
			select {
			case <-ticker.C:
				if err := extendListenKeyTimeout(apiKey); nil != err {
					return
				}
			case <-stopTicker:
				ticker.Stop()
				return
			}
		}
	}()

	go func() {

		defer func() {

			if err := conn.Close(); nil != err {
				errChan <- err
				return
			}

		}()

		for {

			payload, op, err := wsutil.ReadServerData(conn.UnderlyingConn())
			if err != nil {
				errChan <- err
				break
			}

			if op == ws.OpClose {
				err := out.Close()
				if err != nil {
					return
				}
				break
			}

			eventPayload, err := parseOpenPositionEventPayload(payload)
			if nil != err {
				errChan <- err
				break
			}
			eventChan <- eventPayload

		}

	}()

	return &out, nil
}

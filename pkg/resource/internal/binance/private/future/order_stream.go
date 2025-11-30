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

// OrderUpdateEventPayload represents payload of the "ORDER_TRADE_UPDATE" event
type OrderUpdateEventPayload struct {
	EventType       string                        `json:"e"`
	EventTime       int64                         `json:"E"`
	TransactionTime int64                         `json:"T"`
	Order           *OrderUpdateEventPayloadOrder `json:"o"`
}

type OrderUpdateEventPayloadOrder struct {
	Symbol                         string `json:"s,omitempty"`
	ClientOrderID                  string `json:"c,omitempty"`
	Side                           string `json:"S,omitempty"`
	OrderType                      string `json:"o,omitempty"`
	TimeInForce                    string `json:"f,omitempty"`
	OriginalQuantity               string `json:"q,omitempty"`
	OriginalPrice                  string `json:"p,omitempty"`
	AveragePrice                   string `json:"ap,omitempty"`
	StopPrice                      string `json:"sp,omitempty"`
	ExecutionType                  string `json:"x,omitempty"`
	OrderStatus                    string `json:"X,omitempty"`
	OrderID                        int64  `json:"i,omitempty"`
	OrderLastFilledQuantity        string `json:"l,omitempty"`
	OrderFilledAccumulatedQuantity string `json:"z,omitempty"`
	LastFilledPrice                string `json:"L,omitempty"`
	CommissionAsset                string `json:"N,omitempty"`
	Commission                     string `json:"n,omitempty"`
	OrderTradeTime                 int64  `json:"T,omitempty"`
	TradeID                        int64  `json:"t,omitempty"`
	BidsNotional                   string `json:"b,omitempty"`
	AskNotional                    string `json:"a,omitempty"`
	Maker                          bool   `json:"m,omitempty"`
	ReduceOnly                     bool   `json:"R,omitempty"`
	StopPriceWorkingType           string `json:"wt,omitempty"`
	OriginalOrderType              string `json:"ot,omitempty"`
	PositionSide                   string `json:"ps,omitempty"`
	Cp                             bool   `json:"cp,omitempty"`
	ActivationRice                 string `json:"AP,omitempty"`
	CallbackRate                   string `json:"cr,omitempty"`
	RealizedProfit                 string `json:"rp,omitempty"`
}

func parseOrderUpdateEventPayload(payload []byte) (*OrderUpdateEventPayload, error) {
	d := new(OrderUpdateEventPayload)
	if err := json.Unmarshal(payload, d); err != nil {
		return nil, err
	}
	return d, nil
}

// OrderUpdateEvent represents the user private data stream Order Update event.
type OrderUpdateEvent struct {
	Payload OrderUpdateEventPayload
}

// OrderUpdateEventStream represents the user private data stream publishing the Order Update event.
type OrderUpdateEventStream struct {
	connection          net.Conn
	stopKeepAliveTicker chan<- bool
	ReadEvent           <-chan OrderUpdateEvent
	ReadError           <-chan error
}

// Close can be used to close the underlying connection to the exchange, and cleans up the resources acquired by the stream.
func (stream *OrderUpdateEventStream) Close() error {
	stream.stopKeepAliveTicker <- true
	return stream.connection.Close()
}

// CreateOrderUpdateStream creates a WebSocket connection to Binance Future market and returns a channel that sends "Order Update" events from user private data stream. Any error that is occurred during the streaming process, will be sent via returned error channel. If an error occurs before starting the streaming process error will be returned immediately and in this case, output and error returned channels will be nil.
func CreateOrderUpdateStream(apiKey string) (*OrderUpdateEventStream, error) {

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
	eventChan := make(chan OrderUpdateEvent)
	ticker := time.NewTicker(time.Minute * 30)
	stopTicker := make(chan bool)

	out := OrderUpdateEventStream{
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

			eventPayload, err := parseOrderUpdateEventPayload(payload)
			if nil != err {
				errChan <- err
				break
			}

			if eventPayload.EventType == "ORDER_TRADE_UPDATE" {
				eventChan <- OrderUpdateEvent{
					Payload: *eventPayload,
				}
			}

		}

	}()

	return &out, nil
}

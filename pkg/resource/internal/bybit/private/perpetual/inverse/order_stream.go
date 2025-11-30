package inverse

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/url"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type OrderUpdateEventPayloadData struct {
	OrderID        string `json:"order_id,omitempty"`
	OrderLinkID    string `json:"order_link_id,omitempty"`
	Symbol         string `json:"symbol,omitempty"`
	Side           string `json:"side,omitempty"`
	OrderType      string `json:"order_type,omitempty"`
	Price          string `json:"price,omitempty"`
	Qty            int64  `json:"qty,omitempty"`
	LeavesQty      int64  `json:"leaves_qty,omitempty"`
	LastExecPrice  string `json:"last_exec_price,omitempty"`
	CumExecQty     int64  `json:"cum_exec_qty,omitempty"`
	CumExecValue   string `json:"cum_exec_value,omitempty"`
	CumExecFee     string `json:"cum_exec_fee,omitempty"`
	TimeInForce    string `json:"time_in_force,omitempty"`
	CreateType     string `json:"create_type,omitempty"`
	CancelType     string `json:"cancel_type,omitempty"`
	OrderStatus    string `json:"order_status,omitempty"`
	TakeProfit     string `json:"take_profit,omitempty"`
	StopLoss       string `json:"stop_loss,omitempty"`
	TrailingStop   string `json:"trailing_stop,omitempty"`
	ReduceOnly     bool   `json:"reduce_only,omitempty"`
	CloseOnTrigger bool   `json:"close_on_trigger,omitempty"`
	CreateTime     string `json:"create_time,omitempty"`
	UpdateTime     string `json:"update_time,omitempty"`
}

type OrderUpdateEventPayload struct {
	Topic  string                         `json:"topic"`
	Action string                         `json:"action"`
	Data   []*OrderUpdateEventPayloadData `json:"data"`
}

func parseOrderUpdateEventPayload(payload []byte) (*OrderUpdateEventPayload, error) {
	response := new(OrderUpdateEventPayload)
	if err := json.Unmarshal(payload, &response); err != nil {
		return nil, err
	}
	return response, nil
}

type OrderUpdateEvent struct {
	Payload OrderUpdateEventPayload
}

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

func CreateOrderUpdateStream(cfg *config.ConfMap, stream grpc.ServerStream) (*OrderUpdateEventStream, error) {

	creds, err := credentials.GetFromIncomingContext(stream.Context())
	if err != nil {
		return nil, err
	}

	expires := fmt.Sprintf("%v", time.Now().Unix()) + "1000"
	signature, err := getSignature(creds, expires)
	if err != nil {
		return nil, err
	}

	params := url.Values{}
	params.Set("api_key", creds.APIKey)
	params.Set("expires", expires)
	params.Set("signature", signature)

	baseURL := fmt.Sprintf("%s/realtime?%s", cfg.Bybit.WSBaseURL, params.Encode())

	conn, _, err := websocket.DefaultDialer.DialContext(stream.Context(), baseURL, nil)
	if nil != err {
		return nil, err
	}

	errChan := make(chan error)
	eventChan := make(chan OrderUpdateEvent)
	stopTicker := make(chan bool)

	go keepConnectionAlive(conn.UnderlyingConn(), stopTicker)

	if err := subscribe(conn.UnderlyingConn(), []string{"order"}); err != nil {
		return nil, err
	}

	out := OrderUpdateEventStream{
		stopKeepAliveTicker: stopTicker,
		connection:          conn.UnderlyingConn(),
		ReadEvent:           eventChan,
		ReadError:           errChan,
	}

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

			event := new(SubscribeEventT)
			if err := json.Unmarshal(payload, event); err != nil {
				errChan <- err
				log.Println(err)
				break
			}

			eventPayload, err := parseOrderUpdateEventPayload(payload)
			if nil != err {
				errChan <- err
				break
			}

			eventChan <- OrderUpdateEvent{
				Payload: *eventPayload,
			}

		}

	}()

	return &out, nil
}

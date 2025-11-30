package inverse

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"reflect"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type PositionData struct {
	UserID           int    `json:"user_id"`
	Symbol           string `json:"symbol"`
	Size             int    `json:"size"`
	Side             string `json:"side"`
	PositionValue    string `json:"position_value"`
	EntryPrice       string `json:"entry_price"`
	LiqPrice         string `json:"liq_price"`
	BustPrice        string `json:"bust_price"`
	Leverage         string `json:"leverage"`
	OrderMargin      string `json:"order_margin"`
	PositionMargin   string `json:"position_margin"`
	AvailableBalance string `json:"available_balance"`
	TakeProfit       string `json:"take_profit"`
	TpTriggerBy      string `json:"tp_trigger_by"`
	StopLoss         string `json:"stop_loss"`
	SlTriggerBy      string `json:"sl_trigger_by"`
	RealisedPnl      string `json:"realised_pnl"`
	TrailingStop     string `json:"trailing_stop"`
	TrailingActive   string `json:"trailing_active"`
	WalletBalance    string `json:"wallet_balance"`
	RiskID           int    `json:"risk_id"`
	OccClosingFee    string `json:"occ_closing_fee"`
	OccFundingFee    string `json:"occ_funding_fee"`
	AutoAddMargin    int    `json:"auto_add_margin"`
	CumRealisedPnl   string `json:"cum_realised_pnl"`
	PositionStatus   string `json:"position_status"`
	PositionSeq      int    `json:"position_seq"`
}

type SubscribeEventT struct {
	Topic  string          `json:"topic"`
	Action string          `json:"action"`
	Data   []*PositionData `json:"data"`
}

// OpenPositionEvent represents the user private data stream Open Position event.
type OpenPositionEvent struct {
	Payload PositionData
}

// OpenPositionEventStream represents the user private data stream publishing the Open Position event.
type OpenPositionEventStream struct {
	connection          net.Conn
	stopKeepAliveTicker chan<- bool
	ReadEvent           <-chan OpenPositionEvent
	ReadError           <-chan error
}

type Event struct {
	Op   string   `json:"op"`
	Args []string `json:"args"`
}

func subscribe(conn net.Conn, args []string) error {
	payload := Event{
		Op:   "subscribe",
		Args: args,
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	return wsutil.WriteClientMessage(conn, ws.OpText, out)
}

// Close can be used to close the underlying connection to the exchange, and cleans up the resources acquired by the stream.
func (stream *OpenPositionEventStream) Close() error {
	stream.stopKeepAliveTicker <- true
	return stream.connection.Close()
}

func getSignature(creds *credentials.UserCredentials, expires string) (string, error) {
	h := hmac.New(sha256.New, []byte(creds.APISecret))
	_val := fmt.Sprintf("GET/realtime%s", expires)
	if _, err := io.WriteString(h, _val); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func keepConnectionAlive(conn net.Conn, stopTicker chan bool) {
	ticker := time.NewTicker(time.Second * 3)

	for {
		select {
		case <-ticker.C:
			pingPayload, _ := json.Marshal(Event{Op: "ping"})
			_ = wsutil.WriteClientText(conn, pingPayload)
		case <-stopTicker:
			ticker.Stop()
		}
	}

}

// CreateOpenPositionStream creates a WebSocket connection to Bybit market
//   and returns a channel that sends "Open Position" events from user private data stream.
//   Any error that is occurred during the streaming process, will be sent via returned error channel.
//   If an error occurs before starting the streaming process error will be returned immediately and in this case,
//   output and error returned channels will be nil.
func CreateOpenPositionStream(cfg *config.ConfMap, stream grpc.ServerStream) (*OpenPositionEventStream, error) {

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
	eventChan := make(chan OpenPositionEvent)
	stopTicker := make(chan bool)

	go keepConnectionAlive(conn.UnderlyingConn(), stopTicker)

	if err := subscribe(conn.UnderlyingConn(), []string{"position"}); err != nil {
		return nil, err
	}

	out := OpenPositionEventStream{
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

		var previousEvent SubscribeEventT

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
			if err := json.Unmarshal(payload, &event); err != nil {
				fmt.Println(err)
				errChan <- err
				break
			}

			if event.Topic == "position" {
				if len(event.Data) > 0 {
					if reflect.DeepEqual(event.Data, previousEvent.Data) {
						continue
					}

					for _, v := range event.Data {
						eventChan <- OpenPositionEvent{
							Payload: *v,
						}
					}
				}

				previousEvent = *event
			}
		}

	}()

	return &out, nil
}

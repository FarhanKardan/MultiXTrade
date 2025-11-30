package inverse

import (
	"encoding/json"
	"fmt"
	"strings"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type BybitPublicTradeEvent struct {
	Topic string                      `json:"topic"`
	Data  []BybitPublicTradeEventData `json:"data"`
}

type BybitPublicTradeEventData struct {
	Symbol        string  `json:"symbol"`
	TickDirection string  `json:"tick_direction"`
	Price         float64 `json:"price"`
	Size          int64   `json:"size"`
	Timestamp     string  `json:"timestamp"`
	TradeTimeMs   int64   `json:"trade_time_ms"`
	Side          string  `json:"side"`
	TradeID       string  `json:"trade_id"`
}

func HandleTradesGrpcStream(stream grpc.ServerStream, pair *proto.Pair) error {

	conn, _, err := websocket.DefaultDialer.Dial("wss://stream.bybit.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op": "subscribe", "args": ["trade.%s"]}`, strings.ToUpper(pairCurrency.Raw()))
	if err = wsutil.WriteClientText(conn.UnderlyingConn(), []byte(subscribeEvent)); err != nil {
		return err
	}

	go KeepAlive(conn.UnderlyingConn())

	for {

		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		event := new(BybitPublicTradeEvent)
		if err := json.Unmarshal(data, event); err != nil {
			fmt.Println(err)
			return err
		}

		for _, e := range event.Data {
			trade := &proto.BybitInversePerpTrade{
				Symbol: &proto.Pair{
					Symbol:    pairCurrency.Raw(),
					Delimiter: pairCurrency.Delimiter,
				},
				TickDirection: e.TickDirection,
				Price:         float32(e.Price),
				Size:          e.Size,
				Timestamp:     e.Timestamp,
				TradeTimeMs:   e.TradeTimeMs,
				Side:          e.Side,
				TradeId:       e.TradeID,
			}

			if err := stream.SendMsg(trade); err != nil {
				fmt.Println(err)
				return err
			}
		}
	}
}

func (s *Service) Trades(
	req *proto.BybitPublicInversePerpRequest,
	stream proto.BybitPublicInversePerpService_TradesServer,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleTradesGrpcStream(stream, req.Symbol)
}

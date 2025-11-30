package perpetual

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type BitmexPublicTradeEventDataList []*BitmexPublicTradeEventData

type BitmexPublicTradeEvent struct {
	Action string                         `json:"action"`
	Data   BitmexPublicTradeEventDataList `json:"data"`
}

type BitmexPublicTradeEventData struct {
	ForeignNotional float64   `json:"foreignNotional,omitempty"`
	GrossValue      float32   `json:"grossValue,omitempty"`
	HomeNotional    float64   `json:"homeNotional,omitempty"`
	Price           float64   `json:"price,omitempty"`
	Side            string    `json:"side,omitempty"`
	Size            int64     `json:"size,omitempty"`
	Symbol          string    `json:"symbol"`
	TickDirection   string    `json:"tickDirection,omitempty"`
	Timestamp       time.Time `json:"timestamp"`
	TrdMatchID      string    `json:"trdMatchID,omitempty"`
}

func (event *BitmexPublicTradeEventData) ToProto() *proto.BitmexPerpetualTrade {
	return &proto.BitmexPerpetualTrade{
		ForeignNotional: event.ForeignNotional,
		GrossValue:      event.GrossValue,
		HomeNotional:    event.HomeNotional,
		Price:           float32(event.Price),
		Side:            event.Side,
		Size:            event.Size,
		Symbol: &proto.Pair{
			Symbol:    event.Symbol,
			Delimiter: "",
		},
		TickDirection: event.TickDirection,
		Timestamp:     event.Timestamp.String(),
		TrdMatchID:    event.TrdMatchID,
	}

}

func BitmexTradeDataListToProto(data []*BitmexPublicTradeEventData) []*proto.BitmexPerpetualTrade {
	protoData := make([]*proto.BitmexPerpetualTrade, 0)
	for _, d := range data {
		protoData = append(protoData, d.ToProto())
	}
	return protoData
}

func HandleTradeGrpcStream(stream grpc.ServerStream, pair *proto.Pair) error {

	conn, _, err := websocket.DefaultDialer.Dial("wss://www.bitmex.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op": "subscribe", "args": ["trade:%s"]}`, strings.ToUpper(pairCurrency.Raw()))
	if err = wsutil.WriteClientText(conn.UnderlyingConn(), []byte(subscribeEvent)); err != nil {
		return err
	}

	var wg sync.WaitGroup
	interval := time.Second * 5
	heartbeat, err := KeepAlive(&wg, conn, interval)
	if err != nil {
		fmt.Println(err)
		return err
	}

	for {
		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		if string(data) == PONG {
			// reset the timer when a new message comes in
			heartbeat.Reset(2 * interval)
		} else {
			event := new(BitmexPublicTradeEvent)
			if err := json.Unmarshal(data, event); err != nil {
				return err
			}

			if event.Action == string(EventActionPartial) {
				protoData := BitmexTradeDataListToProto(event.Data)
				for _, pd := range protoData {
					if err := stream.SendMsg(pd); err != nil {
						return err
					}
				}
			}

			if event.Data != nil && event.Action == string(EventActionInsert) {
				protoData := BitmexTradeDataListToProto(event.Data)
				for _, pd := range protoData {
					if err := stream.SendMsg(pd); err != nil {
						return err
					}
				}
			}
		}
	}
}

func (s *Service) Trades(
	req *proto.BitmexPublicPerpetualRequest,
	stream proto.BitmexPublicPerpetualService_TradesServer,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleTradeGrpcStream(stream, req.Symbol)
}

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

type LiquidationEvent struct {
	Topic string                `json:"topic"`
	Data  *LiquidationEventData `json:"data"`
}

type LiquidationEventData struct {
	Symbol string `json:"symbol"`
	Side   string `json:"side"`
	Price  string `json:"price"`
	Qty    string `json:"qty"`
	Time   int64  `json:"time"`
}

func (e *LiquidationEvent) ToProto() *proto.BybitInversePerpLiquidation {
	return &proto.BybitInversePerpLiquidation{
		Symbol: StringToPair(e.Data.Symbol),
		Side:   e.Data.Side,
		Price:  e.Data.Price,
		Qty:    e.Data.Qty,
		Time:   e.Data.Time,
	}
}

func HandleLiquidationGrpcStream(stream grpc.ServerStream, pair *proto.Pair) error {

	conn, _, err := websocket.DefaultDialer.Dial("wss://stream.bybit.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op":"subscribe","args":["liquidation.%s"]}`, strings.ToUpper(pairCurrency.Raw()))
	if err = wsutil.WriteClientText(conn.UnderlyingConn(), []byte(subscribeEvent)); err != nil {
		return err
	}

	go KeepAlive(conn.UnderlyingConn())

	for {

		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		event := new(LiquidationEvent)
		if err := json.Unmarshal(data, event); err != nil {
			fmt.Println(err)
		}

		if event.Data != nil {
			if err := stream.SendMsg(event.ToProto()); err != nil {
				return err
			}
		}

	}

}

func (s *Service) Liquidation(
	req *proto.BybitPublicInversePerpRequest,
	stream proto.BybitPublicInversePerpService_LiquidationServer,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleLiquidationGrpcStream(stream, req.Symbol)
}

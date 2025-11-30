package perpetual

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type BitmexPublicLiquidationEvent struct {
	Action string                              `json:"action"`
	Data   []*BitmexPublicLiquidationEventData `json:"data"`
}

type Liquidations struct {
	Items map[string]BitmexPublicLiquidationEventData
}

type BitmexPublicLiquidationEventData struct {
	OrderID   string  `json:"orderID"`
	Symbol    string  `json:"symbol,omitempty"`
	Side      string  `json:"side,omitempty"`
	Price     float32 `json:"price,omitempty"`
	LeavesQty float32 `json:"leavesQty,omitempty"`
	Timestamp string  `json:"timestamp,omitempty"`
}

func (event *BitmexPublicLiquidationEventData) updatePartial(data *BitmexPublicLiquidationEventData) error {
	reflectValue := reflect.ValueOf(data)
	for i := 0; i <= reflectValue.Elem().NumField()-1; i++ {
		field := reflectValue.Elem().Field(i)
		fieldType := reflectValue.Elem().Type().Field(i)
		valueOfEvent := reflect.ValueOf(event)
		eventField := valueOfEvent.Elem().FieldByName(fieldType.Name)

		if eventField.IsValid() && !field.IsZero() {
			eventField.Set(field)
		}
	}
	return nil
}

func (event *BitmexPublicLiquidationEventData) ToProto() *proto.BitmexPerpetualLiquidation {
	return &proto.BitmexPerpetualLiquidation{
		OrderID: event.OrderID,
		Symbol: &proto.Pair{
			Symbol:    event.Symbol,
			Delimiter: "",
		},
		Side:      event.Side,
		Price:     event.Price,
		LeavesQty: event.LeavesQty,
		Timestamp: event.Timestamp,
	}
}

func HandleLiquidationGrpcStream(stream grpc.ServerStream, pair *proto.Pair) error {
	conn, _, err := websocket.DefaultDialer.Dial("wss://www.bitmex.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op": "subscribe", "args": ["liquidation:%s"]}`, pairCurrency.Raw())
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

	var openLiquidations Liquidations

	openLiquidations.Items = make(map[string]BitmexPublicLiquidationEventData)

	for {
		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		if string(data) == PONG {
			// reset the timer when a new message comes in
			heartbeat.Reset(2 * interval)
		} else {
			event := new(BitmexPublicLiquidationEvent)
			if err := json.Unmarshal(data, event); err != nil {
				fmt.Println(err)
			}

			if event.Action == string(EventActionInsert) {
				if event.Data != nil {
					for _, d := range event.Data {
						d.Timestamp = time.Now().UTC().String()

						openLiquidations.Items[d.OrderID] = *d

						if err := stream.SendMsg(d.ToProto()); err != nil {
							return err
						}
					}
				}
			} else {
				if event.Data != nil {
					for _, d := range event.Data {
						for _, ol := range openLiquidations.Items {
							if d.OrderID == ol.OrderID {
								d, ok := openLiquidations.Items[ol.OrderID]
								if ok {
									if event.Action == string(EventActionDelete) {
										delete(openLiquidations.Items, ol.OrderID)
									} else if event.Action == string(EventActionUpdate) {
										err := d.updatePartial(&ol)
										if err != nil {
											break
										}
									}
									break
								}
							}
						}
					}
				}
			}
		}
	}
}

func (s *Service) Liquidation(
	req *proto.BitmexPublicPerpetualRequest,
	stream proto.BitmexPublicPerpetualService_LiquidationServer,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleLiquidationGrpcStream(stream, req.Symbol)
}

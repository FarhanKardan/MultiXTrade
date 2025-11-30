package perpetual

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type Event struct {
	Table     string          `json:"table"`
	Action    string          `json:"action"`
	Symbol    *proto.Pair     `json:"-"`
	Data      []*SnapshotData `json:"data"`
	Asks      []*proto.BitmexPerpetualOrderBookLItem
	Bids      []*proto.BitmexPerpetualOrderBookLItem
	Timestamp string `json:"timestamp"`
}

type EventDataOrderBook struct {
	OrderBook []SnapshotData `json:"order_book"`
}

type SnapshotData struct {
	ID     int64   `json:"id"`
	Price  float64 `json:"price"`
	Side   string  `json:"side"`
	Size   int64   `json:"size"`
	Symbol string  `json:"symbol"`
}

func (e *Event) ToProto() *proto.BitmexPerpetualOrderBookL {
	return &proto.BitmexPerpetualOrderBookL{
		Timestamp: e.Timestamp,
		Bids:      e.Bids,
		Asks:      e.Asks,
		Symbol:    e.Symbol,
	}
}

func (e *Event) SortItems() {
	//Sorting asks
	sort.SliceStable(e.Asks, func(i, j int) bool {
		price1, _ := strconv.ParseFloat(e.Asks[j].Price, 64)
		price2, _ := strconv.ParseFloat(e.Asks[i].Price, 64)
		return price1 < price2
	})

	//Sorting bids
	sort.SliceStable(e.Bids, func(i, j int) bool {
		price1, _ := strconv.ParseFloat(e.Bids[i].Price, 64)
		price2, _ := strconv.ParseFloat(e.Bids[j].Price, 64)
		return price1 > price2
	})
}

func (e *Event) findIDIndex(typ string, id string) (bool, int) {
	var snapshotData []*proto.BitmexPerpetualOrderBookLItem
	switch typ {
	case RecordTypeAsks:
		snapshotData = e.Asks
	case RecordTypeBids:
		snapshotData = e.Bids
	}

	for index, sd := range snapshotData {
		if sd.Id == id {
			return true, index
		}
	}

	return false, 0
}

func (e *Event) Update(data []*proto.BitmexPerpetualOrderBookLItem) error {
	for _, d := range data {
		priceFloat, _ := strconv.ParseFloat(d.Price, 32)
		ok, index := e.findIDIndex(d.Side, d.Id)
		if ok {
			switch d.Side {
			case RecordTypeAsks:
				if priceFloat == 0 {
					prevD := e.Asks[index]
					prevD.Size = d.Size
					e.Asks[index] = prevD
				} else {
					e.Asks[index] = d
				}
			case RecordTypeBids:
				if priceFloat == 0 {
					prevD := e.Bids[index]
					prevD.Size = d.Size
					e.Bids[index] = prevD
				} else {
					e.Bids[index] = d
				}
			}
		}
	}

	return nil
}

func (e *Event) Insert(data []*proto.BitmexPerpetualOrderBookLItem) error {
	for _, d := range data {
		ok, _ := e.findIDIndex(d.Side, d.Id)
		if !ok {
			switch d.Side {
			case RecordTypeAsks:
				e.Asks = append(e.Asks, d)
			case RecordTypeBids:
				e.Bids = append(e.Bids, d)
			}
		}
	}

	return nil
}

func (e *Event) Delete(data []*proto.BitmexPerpetualOrderBookLItem) error {
	for _, d := range data {
		ok, index := e.findIDIndex(d.Side, d.Id)
		if ok {
			switch d.Side {
			case RecordTypeAsks:
				e.Asks = append(e.Asks[:index], e.Asks[index+1:]...)
			case RecordTypeBids:
				e.Bids = append(e.Bids[:index], e.Bids[index+1:]...)
			}
		}
	}

	return nil
}

func (s *SnapshotData) ToProto() *proto.BitmexPerpetualOrderBookLItem {
	return &proto.BitmexPerpetualOrderBookLItem{
		Price: fmt.Sprintf("%f", s.Price),
		Symbol: &proto.Pair{
			Symbol:    s.Symbol,
			Delimiter: "",
		},
		Id:   fmt.Sprintf("%d", s.ID),
		Side: s.Side,
		Size: float32(s.Size),
	}
}

func SnapshotDataToProto(data []*SnapshotData) []*proto.BitmexPerpetualOrderBookLItem {
	protoData := make([]*proto.BitmexPerpetualOrderBookLItem, 0)
	for _, d := range data {
		protoData = append(protoData, d.ToProto())
	}
	return protoData
}

func (e *Event) makeAsksBidsFromData() error {
	for _, d := range e.Data {
		// Buy is bid
		if d.Side == RecordTypeAsks {
			e.Asks = append(e.Asks, d.ToProto())
		}
		// Sell is ask
		if d.Side == RecordTypeBids {
			e.Bids = append(e.Bids, d.ToProto())
		}
	}
	return nil
}

func (e *Event) updateSnapshot(newEvent *Event) error {
	if newEvent.Data != nil && newEvent.Action == string(EventActionDelete) {
		if err := e.Delete(SnapshotDataToProto(newEvent.Data)); err != nil {
			return err
		}
	}

	if newEvent.Data != nil && newEvent.Action == string(EventActionUpdate) {
		if err := e.Update(SnapshotDataToProto(newEvent.Data)); err != nil {
			return err
		}
	}

	if newEvent.Data != nil && newEvent.Action == string(EventActionInsert) {
		if err := e.Insert(SnapshotDataToProto(newEvent.Data)); err != nil {
			return err
		}
	}

	return nil
}

func (e *Event) LimitBids(limit int) []*proto.BitmexPerpetualOrderBookLItem {
	//e.bidsLocker.Lock()
	if len(e.Bids) <= limit {
		return nil
	}
	limitIndex := limit - 1
	return e.Bids[:limitIndex]
	//e.bidsLocker.Unlock()
}

func (e *Event) LimitAsks(limit int) []*proto.BitmexPerpetualOrderBookLItem {
	//e.asksLocker.Lock()
	if len(e.Asks) <= limit {
		return nil
	}
	limitIndex := limit - 1
	return e.Asks[len(e.Asks)-limitIndex:]
	//e.asksLocker.Unlock()
}

func (e *Event) getLimitBook(limit int) *Event {
	bids := e.LimitBids(limit)
	asks := e.LimitAsks(limit)

	var sendEvent Event
	sendEvent.Bids = bids
	sendEvent.Asks = asks
	sendEvent.Symbol = e.Symbol
	sendEvent.Timestamp = e.Timestamp

	return &sendEvent
}

func HandleOrderBookGrpcStream(subscription string, stream grpc.ServerStream, pair *proto.Pair) error {
	conn, _, err := websocket.DefaultDialer.Dial("wss://www.bitmex.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op": "subscribe", "args": ["%s:%s"]}`, subscription, pairCurrency.Raw())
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

	var snapshot *Event

	for {
		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		if string(data) == PONG {
			// reset the timer when a new message comes in
			heartbeat.Reset(2 * interval)
		} else {
			event := new(Event)
			if err := json.Unmarshal(data, event); err != nil {
				return err
			}

			if event.Action == string(EventActionPartial) {
				if err := event.makeAsksBidsFromData(); err != nil {
					fmt.Println(err)
					return err
				}

				snapshot = event
				snapshot.Symbol = pair
				snapshot.SortItems()
				snapshot.Timestamp = time.Now().UTC().String()

				var output *Event
				if event.Table == "orderBookL2" {
					output = snapshot.getLimitBook(200)
				} else {
					output = snapshot
				}

				// send back the new snapshot to client
				if err := stream.SendMsg(output.ToProto()); err != nil {
					fmt.Println(err)
					return err
				}
			} else if event.Action == string(EventActionInsert) ||
				event.Action == string(EventActionDelete) || event.Action == string(EventActionUpdate) {
				// update the snapshot with the new delta data
				if err := snapshot.updateSnapshot(event); err != nil {
					fmt.Println(err)
					return err
				}

				snapshot.Symbol = pair
				snapshot.SortItems()
				snapshot.Timestamp = time.Now().UTC().String()

				var output *Event
				if subscription == "orderBookL2" {
					output = snapshot.getLimitBook(200)
				} else {
					output = snapshot
				}

				// send back the new snapshot to client
				if err := stream.SendMsg(output.ToProto()); err != nil {
					fmt.Println(err)
					return err
				}
			}
		}
	}
}

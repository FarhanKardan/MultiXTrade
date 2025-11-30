package inverse

import (
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type RecordType string

const (
	RecordTypeBids = "Buy"
	RecordTypeAsks = "Sell"
)

type Event struct {
	Topic       string          `json:"topic"`
	Type        string          `json:"type"`
	Data        json.RawMessage `json:"data"`
	CrossSeq    int64           `json:"cross_seq"`
	TimestampE6 int64           `json:"timestamp_e6"`
	Symbol      *proto.Pair     `json:"-"`
	Asks        []*proto.BybitInversePerpOrderBookItem
	Bids        []*proto.BybitInversePerpOrderBookItem
}

type SnapshotData struct {
	ID     int64  `json:"id"`
	Price  string `json:"price"`
	Symbol string `json:"symbol"`
	Side   string `json:"side"`
	Size   int64  `json:"size"`
}

type StreamDeltaData struct {
	Delete []*SnapshotData `json:"delete"`
	Update []*SnapshotData `json:"update"`
	Insert []*SnapshotData `json:"insert"`
}

func (e *Event) SortItems() {
	//Sorting asks
	sort.SliceStable(e.Asks, func(i, j int) bool {
		price1, _ := strconv.ParseFloat(e.Asks[j].Price, 32)
		price2, _ := strconv.ParseFloat(e.Asks[i].Price, 32)
		return price1 < price2
	})

	//Sorting bids
	sort.SliceStable(e.Bids, func(i, j int) bool {
		price1, _ := strconv.ParseFloat(e.Bids[i].Price, 32)
		price2, _ := strconv.ParseFloat(e.Bids[j].Price, 32)
		return price1 > price2
	})
}

func (e *Event) ToProto() *proto.BybitInversePerpOrderBook {
	return &proto.BybitInversePerpOrderBook{
		Timestamp: strconv.FormatInt(e.TimestampE6, 10),
		CrossSeq:  strconv.FormatInt(e.CrossSeq, 10),
		Bids:      e.Bids,
		Asks:      e.Asks,
		Symbol:    e.Symbol,
	}
}

func (s *SnapshotData) ToProto() *proto.BybitInversePerpOrderBookItem {
	return &proto.BybitInversePerpOrderBookItem{
		Price:  s.Price,
		Symbol: StringToPair(s.Symbol),
		Id:     strconv.FormatInt(s.ID, 10),
		Side:   s.Side,
		Size:   float32(s.Size),
	}
}

func (e *Event) LimitBids(limit int) []*proto.BybitInversePerpOrderBookItem {
	//e.bidsLocker.Lock()
	if len(e.Bids) <= limit {
		return nil
	}
	limitIndex := limit - 1
	return e.Bids[:limitIndex]
	//e.bidsLocker.Unlock()
}

func (e *Event) LimitAsks(limit int) []*proto.BybitInversePerpOrderBookItem {
	//e.asksLocker.Lock()
	if len(e.Asks) <= limit {
		return nil
	}
	limitIndex := limit - 1
	return e.Asks[len(e.Asks)-limitIndex:]
	//e.asksLocker.Unlock()
}

func SnapshotDataToProto(data []*SnapshotData) []*proto.BybitInversePerpOrderBookItem {
	protoData := make([]*proto.BybitInversePerpOrderBookItem, 0)
	for _, d := range data {
		protoData = append(protoData, d.ToProto())
	}
	return protoData
}

func (e *Event) updateSnapshot(newEvent *Event) error {
	// If the event.Type is not delta, just return
	if newEvent.Type != "delta" {
		return nil
	}

	data := new(StreamDeltaData)
	if err := json.Unmarshal(newEvent.Data, &data); err != nil {
		return err
	}

	e.TimestampE6 = newEvent.TimestampE6
	e.CrossSeq = newEvent.CrossSeq

	e.drop(SnapshotDataToProto(data.Delete))
	e.update(SnapshotDataToProto(data.Update))
	e.add(SnapshotDataToProto(data.Insert))

	return nil
}

func (e *Event) makeAsksBidsFromData() error {
	// If the event.Type is not snapshot, just return
	if e.Type != "snapshot" {
		return nil
	}

	var initialData []*SnapshotData

	if err := json.Unmarshal(e.Data, &initialData); err != nil {
		log.Println(err)
		return err
	}

	for _, d := range initialData {
		// Buy is bid
		if d.Side == RecordTypeAsks {
			e.Asks = append(e.Asks, d.ToProto())
		}
		// Sell is ask
		if d.Side == RecordTypeBids {
			e.Bids = append(e.Bids, d.ToProto())
		}
	}

	e.Data = nil
	return nil
}

func (e *Event) findPriceIndex(typ string, price string) (bool, int) {
	var snapshotData []*proto.BybitInversePerpOrderBookItem
	switch typ {
	case RecordTypeAsks:
		snapshotData = e.Asks
	case RecordTypeBids:
		snapshotData = e.Bids
	}

	for index, sd := range snapshotData {
		if sd.Price == price {
			return true, index
		}
	}

	return false, 0
}

func (e *Event) drop(data []*proto.BybitInversePerpOrderBookItem) {
	for _, d := range data {
		ok, index := e.findPriceIndex(d.Side, d.Price)
		if ok {
			switch d.Side {
			case RecordTypeAsks:
				//e.asksLocker.Lock()
				e.Asks = append(e.Asks[:index], e.Asks[index+1:]...)
				//e.asksLocker.Unlock()
			case RecordTypeBids:
				//e.bidsLocker.Lock()
				e.Bids = append(e.Bids[:index], e.Bids[index+1:]...)
				//e.bidsLocker.Unlock()
			}
		}
	}
}

func (e *Event) update(data []*proto.BybitInversePerpOrderBookItem) {
	for _, d := range data {
		ok, index := e.findPriceIndex(d.Side, d.Price)
		if ok {
			switch d.Side {
			case RecordTypeAsks:
				//e.asksLocker.Lock()
				e.Asks[index] = d
				//e.asksLocker.Unlock()
			case RecordTypeBids:
				//e.bidsLocker.Lock()
				e.Bids[index] = d
				//e.bidsLocker.Unlock()
			}
		}
	}
}

func (e *Event) add(data []*proto.BybitInversePerpOrderBookItem) {
	for _, d := range data {
		ok, _ := e.findPriceIndex(d.Side, d.Price)
		if !ok {
			switch d.Side {
			case RecordTypeAsks:
				//e.asksLocker.Lock()
				e.Asks = append(e.Asks, d)
				//e.asksLocker.Unlock()
			case RecordTypeBids:
				//e.bidsLocker.Lock()
				e.Bids = append(e.Bids, d)
				//e.bidsLocker.Unlock()
			}
		}
	}
}

func HandleOrderbookGrpcStream(subscription string, stream grpc.ServerStream, pair *proto.Pair) error {
	conn, _, err := websocket.DefaultDialer.Dial("wss://stream.bybit.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op": "subscribe", "args": ["%s.%s"]}`, subscription, strings.ToUpper(pairCurrency.Raw()))
	if err = wsutil.WriteClientText(conn.UnderlyingConn(), []byte(subscribeEvent)); err != nil {
		return err
	}

	go KeepAlive(conn.UnderlyingConn())

	var snapshot *Event

	for {
		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		event := new(Event)
		if err := json.Unmarshal(data, event); err != nil {
			return err
		}

		if event.Type == "snapshot" {
			if err := event.makeAsksBidsFromData(); err != nil {
				return err
			}

			snapshot = event
			snapshot.Symbol = pair
			snapshot.SortItems()

			//sendEvent := snapshot.getLimitBook(10)

			if err := stream.SendMsg(snapshot.ToProto()); err != nil {
				fmt.Println(err)
				return err
			}
		}

		if event.Type == "delta" {
			// update the snapshot with the new delta data
			if err := snapshot.updateSnapshot(event); err != nil {
				fmt.Println(err)
				return err
			}
			snapshot.SortItems()
			//sendEvent := snapshot.getLimitBook(10)

			// send back the new snapshot to client
			if err := stream.SendMsg(snapshot.ToProto()); err != nil {
				fmt.Println(err)
				return err
			}
		}
	}
}

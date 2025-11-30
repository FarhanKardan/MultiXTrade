package future

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type RecordType string

const (
	RecordTypeBids = "Sell"
	RecordTypeAsks = "Buy"
)

type Snapshot struct {
	LastUpdateID                      int64      `json:"lastUpdateId"`
	EventTime                         int64      `json:"E"`
	TransactionTime                   int64      `json:"T"`
	Bids                              [][]string `json:"bids"`
	Asks                              [][]string `json:"asks"`
	PreviousEventFinalUpdateIDInEvent int64      `json:"-"`
}

func (s *Snapshot) SortItems() {
	//Sorting asks
	sort.SliceStable(s.Asks, func(i, j int) bool {
		price1, _ := strconv.ParseFloat(s.Asks[j][0], 32)
		price2, _ := strconv.ParseFloat(s.Asks[i][0], 32)
		return price1 < price2
	})

	//Sorting bids
	sort.SliceStable(s.Bids, func(i, j int) bool {
		price1, _ := strconv.ParseFloat(s.Bids[i][0], 32)
		price2, _ := strconv.ParseFloat(s.Bids[j][0], 32)
		return price1 > price2
	})
}

func (s *Snapshot) LimitAsksAndBids(limit int) {
	var (
		asks [][]string
		bids [][]string
	)

	var acount = 1
	for _, ask := range s.Asks {
		if acount <= limit {
			asks = append(asks, ask)
			acount++
			continue
		}
		break
	}

	var bcount = 1
	for _, bid := range s.Bids {
		if bcount <= limit {
			bids = append(bids, bid)
			bcount++
			continue
		}
		break
	}

	s.Asks = asks
	s.Bids = bids

}

func (s *Snapshot) ToProto() *proto.BinanceFutureOrderBook {
	var (
		asks []*proto.BinanceFutureOrderBookItem
		bids []*proto.BinanceFutureOrderBookItem
	)
	for _, a := range s.Asks {
		asks = append(asks, &proto.BinanceFutureOrderBookItem{
			Price: a[0],
			Size:  a[1],
		})
	}
	for _, b := range s.Bids {
		bids = append(bids, &proto.BinanceFutureOrderBookItem{
			Price: b[0],
			Size:  b[1],
		})
	}
	return &proto.BinanceFutureOrderBook{
		LastUpdateId:    s.LastUpdateID,
		EventTime:       s.EventTime,
		TransactionTime: s.TransactionTime,
		Bids:            bids,
		Asks:            asks,
	}
}

type StreamEvent struct {
	Stream string     `json:"stream"`
	Data   StreamData `json:"data"`
}

type StreamData struct {
	EventType                 string     `json:"e"`
	EventTime                 int64      `json:"E"`
	TransactionTime           int64      `json:"T"`
	FirstUpdateIDInEvent      int64      `json:"U"`
	FinalUpdateIDInEvent      int64      `json:"u"`
	FinalUpdateIDInLastStream int64      `json:"pu"`
	Bids                      [][]string `json:"b"`
	Asks                      [][]string `json:"a"`
}

func pairToString(pair *proto.Pair) string {
	s := strings.Split(pair.Symbol, pair.Delimiter)
	symbol := fmt.Sprintf("%s%s", s[0], s[1])
	return strings.ToLower(symbol)
}

func HandleOrderbookGrpcStream(stream grpc.ServerStream, pair *proto.Pair) error {
	strPair := pairToString(pair)

	snapshot, err := takeSnapshot(strPair)
	if err != nil {
		return err
	}

	conn, _, err := websocket.DefaultDialer.Dial(
		fmt.Sprintf("wss://fstream.binance.com/stream?streams=%s@depth20", strPair),
		nil,
	)
	if err != nil {
		return err
	}

	for {

		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		streamEvent := new(StreamEvent)
		if err := json.Unmarshal(data, streamEvent); err != nil {
			return err
		}

		updateSnapshot, err := snapshot.processEvent(streamEvent)
		if err != nil {
			return err
		}

		if updateSnapshot {
			snapshot, err = takeSnapshot(strPair)
			if err != nil {
				return err
			}
		}

		if snapshot.Asks == nil || snapshot.Bids == nil {
			continue
		}

		newEvent := snapshot
		newEvent.SortItems()
		newEvent.LimitAsksAndBids(10)

		obEvent := newEvent.ToProto()
		obEvent.Symbol = pair

		if err := stream.SendMsg(obEvent); err != nil {
			return err
		}

	}

}

func (s *Snapshot) checkPriceLevelForDrop(typ RecordType, data []string) (bool, error) {

	sizeStr := data[1]
	size, err := strconv.ParseFloat(sizeStr, 64)
	if err != nil {
		return false, err
	}

	if size == 0 {
		price := data[0]
		if err := s.drop(typ, price); err != nil {
			return false, err
		}
		return true, nil
	}

	return false, nil
}

func (s *Snapshot) processRecords(typ RecordType, streamData []string) error {
	dropped, err := s.checkPriceLevelForDrop(typ, streamData)
	if err != nil {
		return err
	}

	if dropped {
		return nil
	}

	updated, err := s.update(typ, streamData)
	if err != nil {
		return err
	}

	if updated {
		return nil
	}

	return s.add(typ, streamData)
}

func (s *Snapshot) processEvent(e *StreamEvent) (updateSnapshot bool, err error) {

	// Drop any event where u (FinalUpdateIDInEvent) is < lastUpdateId in the snapshot
	if e.Data.FinalUpdateIDInEvent < s.LastUpdateID {
		return false, nil
	}

	if s.PreviousEventFinalUpdateIDInEvent != 0 && (e.Data.FinalUpdateIDInEvent != s.PreviousEventFinalUpdateIDInEvent) {
		// return true means update the snapshot
		return true, nil
	}

	// If the quantity is 0, remove the price level for bids
	for _, bid := range e.Data.Bids {
		if err := s.processRecords(RecordTypeBids, bid); err != nil {
			return false, err
		}
	}

	// If the quantity is 0, remove the price level for asks
	for _, ask := range e.Data.Asks {
		if err := s.processRecords(RecordTypeAsks, ask); err != nil {
			return false, err
		}
	}

	s.PreviousEventFinalUpdateIDInEvent = e.Data.FinalUpdateIDInEvent
	return false, nil
}

func takeSnapshot(symbol string) (*Snapshot, error) {
	httpClient := new(http.Client)
	if proxyURL := os.Getenv("HTTP_PROXY"); proxyURL != "" {
		proxy, err := url.Parse(proxyURL)
		if err != nil {
			return nil, err
		}
		httpClient.Transport = &http.Transport{
			Proxy: http.ProxyURL(proxy),
		}
	}

	response, err := httpClient.Get(fmt.Sprintf("https://fapi.binance.com/fapi/v1/depth?symbol=%s&limit=20", symbol))
	if err != nil {
		return nil, err
	}

	snapshot := new(Snapshot)
	if err := json.NewDecoder(response.Body).Decode(snapshot); err != nil {
		return nil, err
	}

	return snapshot, nil
}

func (s *Snapshot) findPriceIndex(typ RecordType, price string) (bool, int) {
	var snapshotData [][]string
	switch typ {
	case RecordTypeAsks:
		snapshotData = s.Asks
	case RecordTypeBids:
		snapshotData = s.Bids
	}

	for index, sd := range snapshotData {
		if sd[0] == price {
			return true, index
		}
	}

	return false, 0
}

func (s *Snapshot) drop(typ RecordType, price string) error {
	ok, index := s.findPriceIndex(typ, price)
	if ok {
		switch typ {
		case RecordTypeAsks:
			s.Asks = append(s.Asks[:index], s.Asks[index+1:]...)
		case RecordTypeBids:
			s.Bids = append(s.Bids[:index], s.Bids[index+1:]...)
		}
	}
	return nil
}

func (s *Snapshot) update(typ RecordType, data []string) (bool, error) {
	ok, index := s.findPriceIndex(typ, data[0])
	if ok {
		switch typ {
		case RecordTypeAsks:
			s.Asks[index] = data
			return true, nil
		case RecordTypeBids:
			s.Bids[index] = data
			return true, nil
		}
	}
	return false, nil
}

func (s *Snapshot) add(typ RecordType, data []string) error {
	ok, _ := s.findPriceIndex(typ, data[0])
	if !ok {
		switch typ {
		case RecordTypeAsks:
			s.Asks = append(s.Asks, data)
		case RecordTypeBids:
			s.Bids = append(s.Bids, data)
		}
	}
	return nil
}

func (s *Service) OrderBookL25(
	req *proto.BinancePublicFutureRequest,
	stream proto.BinancePublicFutureService_OrderBookL25Server,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleOrderbookGrpcStream(stream, req.Symbol)
}

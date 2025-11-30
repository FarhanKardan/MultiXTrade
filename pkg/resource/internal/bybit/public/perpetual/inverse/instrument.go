package inverse

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type EventType string

const (
	EventTypeSnapshot EventType = "snapshot"
	EventTypeDelta    EventType = "delta"
)

type BybitPublicInstrumentEvent struct {
	Topic       string          `json:"topic"`
	Type        string          `json:"type"`
	Data        json.RawMessage `json:"data"`
	CrossSeq    int64           `json:"cross_seq"`
	TimestampE6 int64           `json:"timestamp_e6"`
}

type InstrumentStreamDeltaData struct {
	Update []*BybitPublicInstrumentEventData `json:"update"`
}

func (event *BybitPublicInstrumentEventData) updateSnapshot(d []byte) error {

	data := new(InstrumentStreamDeltaData)
	if err := json.Unmarshal(d, &data); err != nil {
		return err
	}

	for _, u := range data.Update {
		reflectValue := reflect.ValueOf(u)
		for i := 0; i <= reflectValue.Elem().NumField()-1; i++ {
			field := reflectValue.Elem().Field(i)
			fieldType := reflectValue.Elem().Type().Field(i)

			if !field.IsValid() || fieldType.Name == "ID" {
				continue
			}

			valueOfEvent := reflect.ValueOf(event)
			eventField := valueOfEvent.Elem().FieldByName(fieldType.Name)
			if eventField.IsValid() && !field.IsZero() {
				eventField.Set(field)
			}
		}
	}

	return nil
}

type BybitPublicInstrumentEventData struct {
	ID                     int64  `json:"id,omitempty"`
	Symbol                 string `json:"symbol,omitempty"`
	LastPriceE4            int64  `json:"last_price_e4,omitempty"`
	LastPrice              string `json:"last_price,omitempty"`
	LastTickDirection      string `json:"last_tick_direction,omitempty"`
	PrevPrice24HE4         int64  `json:"prev_price_24h_e4,omitempty"`
	PrevPrice24H           string `json:"prev_price_24h,omitempty"`
	Price24HPcntE6         int64  `json:"price_24h_pcnt_e6,omitempty"`
	HighPrice24HE4         int64  `json:"high_price_24h_e4,omitempty"`
	HighPrice24H           string `json:"high_price_24h,omitempty"`
	LowPrice24HE4          int64  `json:"low_price_24h_e4,omitempty"`
	LowPrice24H            string `json:"low_price_24h,omitempty"`
	PrevPrice1HE4          int64  `json:"prev_price_1h_e4,omitempty"`
	PrevPrice1H            string `json:"prev_price_1h,omitempty"`
	Price1HPcntE6          int64  `json:"price_1h_pcnt_e6,omitempty"`
	MarkPriceE4            int64  `json:"mark_price_e4,omitempty"`
	MarkPrice              string `json:"mark_price,omitempty"`
	IndexPriceE4           int64  `json:"index_price_e4,omitempty"`
	IndexPrice             string `json:"index_price"`
	OpenInterest           int64  `json:"open_interest,omitempty"`
	OpenValueE8            int64  `json:"open_value_e8,omitempty"`
	TotalTurnoverE8        int64  `json:"total_turnover_e8,omitempty"`
	Turnover24HE8          int64  `json:"turnover_24h_e8,omitempty"`
	TotalVolume            int64  `json:"total_volume,omitempty"`
	Volume24H              int64  `json:"volume_24h,omitempty"`
	FundingRateE6          int64  `json:"funding_rate_e6,omitempty"`
	PredictedFundingRateE6 int64  `json:"predicted_funding_rate_e6,omitempty"`
	CrossSeq               int64  `json:"cross_seq,omitempty"`
	CreatedAt              string `json:"created_at,omitempty"`
	UpdatedAt              string `json:"updated_at,omitempty"`
	NextFundingTime        string `json:"next_funding_time,omitempty"`
	Bid1PriceE4            int64  `json:"bid1_price_e4,omitempty"`
	Bid1Price              string `json:"bid1_price,omitempty"`
	Ask1PriceE4            int64  `json:"ask1_price_e4,omitempty"`
	Ask1Price              string `json:"ask1_price,omitempty"`
}

func (event *BybitPublicInstrumentEventData) ToProto() *proto.BybitInversePerpInstrument {
	return &proto.BybitInversePerpInstrument{
		Id:                     event.ID,
		Symbol:                 event.Symbol,
		LastPriceE4:            event.LastPriceE4,
		LastPrice:              event.LastPrice,
		LastTickDirection:      event.LastTickDirection,
		PrevPrice_24HE4:        event.PrevPrice24HE4,
		PrevPrice_24H:          event.PrevPrice24H,
		Price_24HPcntE6:        event.Price24HPcntE6,
		HighPrice_24HE4:        event.HighPrice24HE4,
		HighPrice_24H:          event.HighPrice24H,
		LowPrice_24HE4:         event.LowPrice24HE4,
		LowPrice_24H:           event.LowPrice24H,
		PrevPrice_1HE4:         event.PrevPrice1HE4,
		PrevPrice_1H:           event.PrevPrice1H,
		Price_1HPcntE6:         event.Price1HPcntE6,
		MarkPriceE4:            event.MarkPriceE4,
		MarkPrice:              event.MarkPrice,
		IndexPriceE4:           event.IndexPriceE4,
		IndexPrice:             event.IndexPrice,
		OpenInterest:           event.OpenInterest,
		OpenValueE8:            event.OpenValueE8,
		TotalTurnoverE8:        event.TotalTurnoverE8,
		Turnover_24HE8:         event.Turnover24HE8,
		TotalVolume:            event.TotalVolume,
		Volume_24H:             event.Volume24H,
		FundingRateE6:          event.FundingRateE6,
		PredictedFundingRateE6: event.PredictedFundingRateE6,
		CrossSeq:               event.CrossSeq,
		CreatedAt:              event.CreatedAt,
		UpdatedAt:              event.UpdatedAt,
		NextFundingTime:        event.NextFundingTime,
		Bid1PriceE4:            event.Bid1PriceE4,
		Bid1Price:              event.Bid1Price,
		Ask1PriceE4:            event.Ask1PriceE4,
		Ask1Price:              event.Ask1Price,
	}

}

func HandleInstrumentGrpcStream(stream grpc.ServerStream, pair *proto.Pair) error {

	conn, _, err := websocket.DefaultDialer.Dial("wss://stream.bybit.com/realtime", nil)
	if err != nil {
		return err
	}

	pairCurrency, err := currency.NewWithSymbolString(pair.Symbol)
	if err != nil {
		return fmt.Errorf("could not match given pair with a valid currency")
	}

	subscribeEvent := fmt.Sprintf(`{"op": "subscribe", "args": ["instrument_info.100ms.%s"]}`, strings.ToUpper(pairCurrency.Raw()))
	if err = wsutil.WriteClientText(conn.UnderlyingConn(), []byte(subscribeEvent)); err != nil {
		return err
	}

	go KeepAlive(conn.UnderlyingConn())

	var snapshot *BybitPublicInstrumentEventData

	for {
		data, err := wsutil.ReadServerText(conn.UnderlyingConn())
		if err != nil {
			return err
		}

		event := new(BybitPublicInstrumentEvent)
		if err := json.Unmarshal(data, event); err != nil {
			return err
		}

		if event.Type == string(EventTypeSnapshot) {
			data := new(BybitPublicInstrumentEventData)
			if err := json.Unmarshal(event.Data, &data); err != nil {
				return err
			}

			snapshot = data
			if err := stream.SendMsg(data.ToProto()); err != nil {
				return err
			}
		}

		if event.Type == string(EventTypeDelta) {
			// update the snapshot with the new delta data
			if err := snapshot.updateSnapshot(event.Data); err != nil {
				return err
			}

			// send back the new snapshot to client
			if err := stream.SendMsg(snapshot.ToProto()); err != nil {
				return err
			}
		}
	}
}

func (s *Service) Instrument(
	req *proto.BybitPublicInversePerpRequest,
	stream proto.BybitPublicInversePerpService_InstrumentServer,
) error {

	if req.Symbol == nil {
		return fmt.Errorf("symbol is required")
	}

	return HandleInstrumentGrpcStream(stream, req.Symbol)
}

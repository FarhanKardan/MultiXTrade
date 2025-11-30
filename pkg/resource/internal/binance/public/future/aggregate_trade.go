package future

import (
	"fmt"

	"git.aping.dev/back-end/proto"
	"github.com/tidwall/gjson"
)

func NewAggregatedTradePayload(payload []byte) (*proto.BinanceFutureAggregatedTrade, error) {
	eventType := gjson.GetBytes(payload, "data.e").String()
	eventTime := gjson.GetBytes(payload, "data.E").Int()
	symbol := gjson.GetBytes(payload, "data.s").String()
	tradeID := gjson.GetBytes(payload, "data.a").Int()
	price := gjson.GetBytes(payload, "data.p").String()
	quantity := gjson.GetBytes(payload, "data.q").String()
	firstTradeID := gjson.GetBytes(payload, "data.f").String()
	lastTradeID := gjson.GetBytes(payload, "data.l").String()
	timestamp := gjson.GetBytes(payload, "data.T").Int()
	maker := gjson.GetBytes(payload, "data.m").Bool()

	return &proto.BinanceFutureAggregatedTrade{
		EventType: eventType,
		EventTime: eventTime,
		Symbol: &proto.Pair{
			Symbol: symbol,
		},
		AggregateTradeId: tradeID,
		Price:            price,
		Quantity:         quantity,
		FirstTradeId:     firstTradeID,
		LastTradeId:      lastTradeID,
		TradeTime:        timestamp,
		MarketMaker:      maker,
	}, nil
}

func (s *Service) AggregatedTrade(
	req *proto.BinancePublicFutureRequest,
	stream proto.BinancePublicFutureService_AggregatedTradeServer,
) error {

	streamName := fmt.Sprintf("%s@aggTrade", req.Symbol)
	opStream, err := CreateStream(streamName)
	if nil != err {
		return err
	}

	defer func(opStream *EventStream) {
		err := opStream.Close()
		if err != nil {
			fmt.Println(err)
			return
		}
	}(opStream)

	for {
		select {
		case <-stream.Context().Done():
			// closing binance connection
			// if our grpc stream connection closes
			if err := opStream.Close(); nil != err {
				return err
			}
		case err := <-opStream.ReadError:

			// if we got and error from binance
			// we can send it back to client in here
			if err := stream.SendMsg(err); nil != err {
				return err
			}
		case event := <-opStream.ReadEvent:

			// creating a new payload from trade
			payload, err := NewAggregatedTradePayload(event)
			if err != nil {
				return err
			}

			if payload.AggregateTradeId != 0 {
				// sending trade back to client
				if err := stream.Send(payload); nil != err {
					return err
				}
			}

		}
	}

}

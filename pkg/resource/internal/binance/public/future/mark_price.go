package future

import (
	"fmt"

	"git.aping.dev/back-end/proto"
	"github.com/tidwall/gjson"
)

func NewMarkPricePayload(payload []byte) (*proto.BinanceFutureMarkPrice, error) {
	eventType := gjson.GetBytes(payload, "data.e").String()
	eventTime := gjson.GetBytes(payload, "data.E").Int()
	symbol := gjson.GetBytes(payload, "data.s").String()
	markPrice := gjson.GetBytes(payload, "data.p").String()
	indexPrice := gjson.GetBytes(payload, "data.i").String()
	estimatedSettlePrice := gjson.GetBytes(payload, "data.P").String()
	fundingRate := gjson.GetBytes(payload, "data.r").String()
	nextFundingTime := gjson.GetBytes(payload, "data.T").Int()

	return &proto.BinanceFutureMarkPrice{
		EventType: eventType,
		EventTime: eventTime,
		Symbol: &proto.Pair{
			Symbol: symbol,
		},
		MarkPrice:            markPrice,
		IndexPrice:           indexPrice,
		EstimatedSettlePrice: estimatedSettlePrice,
		FundingRate:          fundingRate,
		NextFundingTime:      nextFundingTime,
	}, nil
}

func (s *Service) MarkPrice(
	req *proto.BinancePublicFutureRequest,
	stream proto.BinancePublicFutureService_MarkPriceServer,
) error {

	streamName := fmt.Sprintf("%s@markPrice", req.Symbol)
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
			payload, err := NewMarkPricePayload(event)
			if err != nil {
				return err
			}

			// sending trade back to client
			if err := stream.Send(payload); nil != err {
				return err
			}

		}
	}

}

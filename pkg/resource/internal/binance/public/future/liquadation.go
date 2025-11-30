package future

import (
	"fmt"

	"git.aping.dev/back-end/proto"
	"github.com/tidwall/gjson"
)

func NewLiquidationPayload(payload []byte) (*proto.BinanceFutureLiquidation, error) {
	eventType := gjson.GetBytes(payload, "data.e").String()
	eventTime := gjson.GetBytes(payload, "data.E").Int()
	symbol := gjson.GetBytes(payload, "data.o.s").String()
	side := gjson.GetBytes(payload, "data.o.S").String()
	orderType := gjson.GetBytes(payload, "data.o.o").String()
	timeInForce := gjson.GetBytes(payload, "data.o.f").String()
	originalQuantity := gjson.GetBytes(payload, "data.o.q").String()
	price := gjson.GetBytes(payload, "data.o.p").String()
	averagePrice := gjson.GetBytes(payload, "data.o.ap").String()
	orderStatus := gjson.GetBytes(payload, "data.o.X").String()
	lastFilledQuantity := gjson.GetBytes(payload, "data.o.l").String()
	filledAccumulatedQuantity := gjson.GetBytes(payload, "data.o.z").String()
	tradeTime := gjson.GetBytes(payload, "data.o.T").String()

	return &proto.BinanceFutureLiquidation{
		EventType: eventType,
		EventTime: eventTime,
		Order: &proto.BinanceFutureLiquidationOrder{
			Symbol: &proto.Pair{
				Symbol: symbol,
			},
			Side:                      side,
			OrderType:                 orderType,
			TimeInForce:               timeInForce,
			OriginalQuantity:          originalQuantity,
			Price:                     price,
			AveragePrice:              averagePrice,
			OrderStatus:               orderStatus,
			LastFilledQuantity:        lastFilledQuantity,
			FilledAccumulatedQuantity: filledAccumulatedQuantity,
			OrderTradeTime:            tradeTime,
		},
	}, nil
}

func (s *Service) Liquidation(
	req *proto.BinancePublicFutureRequest,
	stream proto.BinancePublicFutureService_LiquidationServer,
) error {

	streamName := fmt.Sprintf("%s@forceOrder", req.Symbol)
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
			payload, err := NewLiquidationPayload(event)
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

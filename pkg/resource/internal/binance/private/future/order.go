package future

import (
	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
)

type writableOrderUpdatesStream struct {
	stream proto.BinancePrivateFutureService_OrderServer
}

type OrderUpdate struct {
	Symbol     string
	Type       string
	Side       string
	Price      string
	Amount     string
	Filled     string
	ReduceOnly bool
	PostOnly   bool
}

type OrderUpdateWriter interface {
	Write(order OrderUpdateEventPayload) error
	WriteErr(err error) error
}

type HandleConnectOrderUpdateRequest struct {
	UserStream OrderUpdateWriter
	UserAPIKey string
}

func HandleConnectOrderUpdate(req HandleConnectOrderUpdateRequest) error {
	stream, err := CreateOrderUpdateStream(req.UserAPIKey)
	if nil != err {
		return err
	}

	// streamer's job:
	defer func(stream *OrderUpdateEventStream) {
		err := stream.Close()
		if err != nil {
			return
		}
	}(stream)

	for {
		select {
		case err := <-stream.ReadError:
			if err := req.UserStream.WriteErr(err); nil != err {
				return err
			}
		case event := <-stream.ReadEvent:
			if err := req.UserStream.Write(event.Payload); nil != err {
				return err
			}
		}
	}

}

func (w *writableOrderUpdatesStream) Write(u OrderUpdateEventPayload) error {
	return w.stream.Send(&proto.BinanceFutureOrder{
		Symbol:                         stringToPair(u.Order.Symbol),
		ClientOrderId:                  u.Order.ClientOrderID,
		Side:                           u.Order.Side,
		OrderType:                      u.Order.OrderType,
		TimeInForce:                    u.Order.TimeInForce,
		OriginalQuantity:               u.Order.OriginalQuantity,
		OriginalPrice:                  u.Order.OriginalPrice,
		AveragePrice:                   u.Order.AveragePrice,
		StopPrice:                      u.Order.StopPrice,
		ExecutionType:                  u.Order.ExecutionType,
		OrderStatus:                    u.Order.OrderStatus,
		OrderId:                        u.Order.OrderID,
		Order_LastFilledQuantity:       u.Order.OrderLastFilledQuantity,
		OrderFilledAccumulatedQuantity: u.Order.OrderFilledAccumulatedQuantity,
		LastFilledPrice:                u.Order.LastFilledPrice,
		CommissionAsset:                u.Order.CommissionAsset,
		Commission:                     u.Order.Commission,
		OrderTradeTime:                 u.Order.OrderTradeTime,
		TradeId:                        u.Order.TradeID,
		BidsNotional:                   u.Order.BidsNotional,
		AskNotional:                    u.Order.AskNotional,
		Maker:                          u.Order.Maker,
		ReduceOnly:                     u.Order.ReduceOnly,
		StopPriceWorkingType:           u.Order.StopPriceWorkingType,
		OriginalOrderType:              u.Order.OriginalOrderType,
		PositionSide:                   u.Order.PositionSide,
		Cp:                             u.Order.Cp,
		ActivationRice:                 u.Order.ActivationRice,
		CallbackRate:                   u.Order.CallbackRate,
		RealizedProfit:                 u.Order.RealizedProfit,
		EventTime:                      u.EventTime,
		TransactionTime:                u.TransactionTime,
	})
}

func (w *writableOrderUpdatesStream) WriteErr(err error) error {
	// FIXME: find a way to send errors to client
	return w.stream.SendMsg(err)
}

func (s *Service) Order(
	req *proto.BinancePrivateFutureRequest,
	stream proto.BinancePrivateFutureService_OrderServer,
) error {

	creds, err := credentials.GetFromIncomingContext(stream.Context())
	if err != nil {
		return err
	}

	handlerRequest := HandleConnectOrderUpdateRequest{
		UserStream: &writableOrderUpdatesStream{stream},
		UserAPIKey: creds.APIKey,
	}
	return HandleConnectOrderUpdate(handlerRequest)
}

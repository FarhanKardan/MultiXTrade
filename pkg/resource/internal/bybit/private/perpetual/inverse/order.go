package inverse

import (
	"fmt"

	"git.aping.dev/back-end/proto"
)

type writableOrderUpdatesStream struct {
	stream proto.BybitPrivateInversePerpService_OrderServer
}

func (w *writableOrderUpdatesStream) Write(pos OrderUpdateEventPayload) error {
	for _, p := range pos.Data {
		if err := w.stream.Send(&proto.BybitInversePerpOrder{
			OrderId:        p.OrderID,
			OrderLinkId:    p.OrderLinkID,
			Symbol:         stringToPair(p.Symbol),
			Side:           p.Side,
			OrderType:      p.OrderType,
			Price:          p.Price,
			Qty:            p.Qty,
			LeavesQty:      p.LeavesQty,
			LastExecPrice:  p.LastExecPrice,
			CumExecQty:     p.CumExecQty,
			CumExecValue:   p.CumExecValue,
			CumExecFee:     p.CumExecFee,
			TimeInForce:    p.TimeInForce,
			CreateType:     p.CreateType,
			CancelType:     p.CancelType,
			OrderStatus:    p.OrderStatus,
			TakeProfit:     p.TakeProfit,
			StopLoss:       p.StopLoss,
			TrailingStop:   p.TrailingStop,
			ReduceOnly:     p.ReduceOnly,
			CloseOnTrigger: p.CloseOnTrigger,
			CreateTime:     p.CreateTime,
			UpdateTime:     p.UpdateTime,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (w *writableOrderUpdatesStream) WriteErr(err error) error {
	// FIXME: find a way to send errors to client
	return w.stream.SendMsg(err)
}

func (srv *Service) Order(
	req *proto.BybitPrivateInversePerpRequest,
	s proto.BybitPrivateInversePerpService_OrderServer,
) error {

	opStream, err := CreateOrderUpdateStream(srv.cfg, s)
	if nil != err {
		return err
	}

	defer func(opStream *OrderUpdateEventStream) {
		err := opStream.Close()
		if err != nil {
			fmt.Println(err)
			return
		}
	}(opStream)

	stream := writableOrderUpdatesStream{s}

	for {
		select {
		case <-s.Context().Done():
			return opStream.Close()
		case err := <-opStream.ReadError:
			if rErr := stream.WriteErr(err); rErr != nil {
				return rErr
			}
		case event := <-opStream.ReadEvent:
			if err := stream.Write(event.Payload); nil != err {
				return err
			}
		}
	}
}

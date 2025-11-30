package inverse

import (
	"fmt"

	"git.aping.dev/back-end/proto"
)

type writableOpenPositionStream struct {
	stream proto.BybitPrivateInversePerpService_PositionServer
}

func (w *writableOpenPositionStream) Write(p PositionData) error {

	err := w.stream.Send(&proto.BybitInversePerpPosition{
		UserId:         int64(p.UserID),
		Symbol:         stringToPair(p.Symbol),
		Size:           int64(p.Size),
		Side:           p.Side,
		PositionValue:  p.PositionValue,
		EntryPrice:     p.EntryPrice,
		LiqPrice:       p.LiqPrice,
		BustPrice:      p.BustPrice,
		Leverage:       p.Leverage,
		OrderMargin:    p.OrderMargin,
		PositionMargin: p.PositionMargin,
		OccClosingFee:  p.OccClosingFee,
		TakeProfit:     p.TakeProfit,
		TpTriggerBy:    p.TpTriggerBy,
		StopLoss:       p.StopLoss,
		SlTriggerBy:    p.SlTriggerBy,
		RealisedPnl:    p.RealisedPnl,
		CumRealisedPnl: p.CumRealisedPnl,
		PositionSeq:    int64(p.PositionSeq),
	})

	if err != nil {
		return err
	}

	return nil
}

func (w *writableOpenPositionStream) WriteErr(err error) error {
	// FIXME: find a way to send errors to client
	return w.stream.SendMsg(err)
}

func (srv *Service) Position(
	r *proto.BybitPrivateInversePerpRequest,
	s proto.BybitPrivateInversePerpService_PositionServer,
) error {

	opStream, err := CreateOpenPositionStream(srv.cfg, s)
	if nil != err {
		return err
	}

	defer func(opStream *OpenPositionEventStream) {
		err := opStream.Close()
		if err != nil {
			fmt.Println(err)
			return
		}
	}(opStream)

	stream := writableOpenPositionStream{s}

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

package future

import (
	"fmt"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
)

type writableOpenPositionStream struct {
	stream proto.BinancePrivateFutureService_PositionServer
}

type AccountUpdateWriter interface {
	Write(payload *BalanceAndPositionUpdatePayload) error
	WriteErr(err error) error
}

type HandleConnectAccountUpdateRequest struct {
	UserStream AccountUpdateWriter
	UserAPIKey string
}

func HandleConnectAccountUpdate(req HandleConnectAccountUpdateRequest) error {

	stream, err := CreateAccountUpdateStream(req.UserAPIKey)
	if nil != err {
		return err
	}

	defer func(stream *OpenPositionEventStream) {
		err := stream.Close()
		if err != nil {
			fmt.Println(err)
		}
	}(stream)

	for {
		select {
		case err := <-stream.ReadError:
			if err := req.UserStream.WriteErr(err); nil != err {
				return err
			}
		case event := <-stream.ReadEvent:
			if err := req.UserStream.Write(event); nil != err {
				return err
			}
		}
	}

}

func (w *writableOpenPositionStream) Write(p *BalanceAndPositionUpdatePayload) error {

	if p.UpdateData != nil {
		for _, d := range p.UpdateData.Position {
			if err := w.stream.Send(&proto.BinanceFuturePosition{
				Symbol:             stringToPair(d.Symbol),
				PositionAmount:     d.PositionAmount,
				EntryPrice:         d.EntryPrice,
				AccumulateRealized: d.AccumulateRealized,
				UnrealizedPnl:      d.UnrealizedPnL,
				PositionSide:       d.PositionSide,
				IsolatedWallet:     d.IsolatedWallet,
				MarginType:         d.MarginType,
				EventTime:          p.EventTime,
				TransactionTime:    p.TransactionTime,
			}); err != nil {
				return err
			}
		}
	}

	return nil
}

func (w *writableOpenPositionStream) WriteErr(err error) error {
	// FIXME: find a way to send errors to client
	return w.stream.SendMsg(err)
}

func (s *Service) Position(
	req *proto.BinancePrivateFutureRequest,
	stream proto.BinancePrivateFutureService_PositionServer,
) error {

	creds, err := credentials.GetFromIncomingContext(stream.Context())
	if err != nil {
		return err
	}

	handlerRequest := HandleConnectAccountUpdateRequest{
		UserStream: &writableOpenPositionStream{stream},
		UserAPIKey: creds.APIKey,
	}

	return HandleConnectAccountUpdate(handlerRequest)
}

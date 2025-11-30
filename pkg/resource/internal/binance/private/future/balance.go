package future

import (
	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/proto"
)

type writableAccountBalanceStream struct {
	stream proto.BinancePrivateFutureService_BalanceServer
}

func (w *writableAccountBalanceStream) Write(p *BalanceAndPositionUpdatePayload) error {

	if p.UpdateData != nil {
		for _, d := range p.UpdateData.Balance {

			if err := w.stream.Send(&proto.BinanceFutureBalance{
				Asset:              d.Asset,
				WalletBalance:      d.WalletBalance,
				CrossWalletBalance: d.CrossWalletBalance,
				BalanceChange:      d.BalanceChange,
				EventTime:          p.EventTime,
				TransactionTime:    p.TransactionTime,
			}); err != nil {
				return err
			}

		}
	}

	return nil
}

func (w *writableAccountBalanceStream) WriteErr(err error) error {
	// FIXME: find a way to send errors to client
	return w.stream.SendMsg(err)
}

func (s *Service) Balance(
	req *proto.BinancePrivateFutureRequest,
	stream proto.BinancePrivateFutureService_BalanceServer,
) error {

	creds, err := credentials.GetFromIncomingContext(stream.Context())
	if err != nil {
		return err
	}

	handlerRequest := HandleConnectAccountUpdateRequest{
		UserStream: &writableAccountBalanceStream{stream},
		UserAPIKey: creds.APIKey,
	}

	return HandleConnectAccountUpdate(handlerRequest)
}

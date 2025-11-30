package inverse

import (
	"context"
	"fmt"
	"strconv"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/pkg/general/pkg/currency"
	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
	pb "google.golang.org/protobuf/proto"
)

type Instrument struct {
}

func ProxyInstrument(ctx context.Context, cfg *config.ConfMap) *prxy.ClientRegistration {
	copyCtx, err := credentials.CopyContext(ctx)
	if err != nil {
		fmt.Println(err)
	}

	i := Instrument{}

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Bybit.Proxy.External, "proto.BybitPublicInversePerpService",
			"Instrument", false),
		PreWrapper:    i.preWrapper(),
		InputWrapper:  i.inputWrapper(),
		OutputWrapper: i.outputWrapper(),
	}

	return client
}

func (i *Instrument) preWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		return nil, nil
	}
}

func (i *Instrument) inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		event := new(proto.ExchangePublicRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		return &proto.BybitPublicInversePerpRequest{
			Symbol: event.Symbol,
		}, nil
	}
}

func (i *Instrument) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		instrument := new(proto.BybitInversePerpInstrument)
		if err := msg.UnmarshalTo(instrument); nil != err {
			fmt.Println(err)
			return nil, err
		}

		pair, err := currency.NewWithSymbolString(instrument.Symbol)
		if err != nil {
			return nil, err
		}

		//timestampTs, err := strconv.ParseInt(instrument.UpdatedAt, 10, 64)
		//if err != nil {
		//	return nil, fmt.Errorf("could not parse Bybit timestamp")
		//}

		instrumentProto := &proto.Instrument{
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			OpenInterest: strconv.FormatInt(instrument.OpenInterest, 10),
			FundingRate:  strconv.FormatInt(instrument.FundingRateE6, 10),
			Timestamp:    0,
			MarkPrice:    instrument.MarkPrice,
			IndexPrice:   instrument.IndexPrice,
			LastPrice:    instrument.LastPrice,
			TotalVolume:  strconv.FormatInt(instrument.TotalVolume, 10),
		}

		resp := &proto.ExchangePublicInstrumentResponse{
			Exchange: proto.EXCHANGE_NAME_BYBIT,
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Instrument: instrumentProto,
		}

		fmt.Println(resp)

		return resp, nil
	}
}

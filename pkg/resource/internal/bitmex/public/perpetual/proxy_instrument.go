package perpetual

import (
	"context"
	"fmt"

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
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Bitmex.Proxy.External, "proto.BitmexPublicPerpetualService",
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

		return &proto.BitmexPublicPerpetualRequest{
			Symbol: event.Symbol,
		}, nil
	}
}

func (i *Instrument) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		instrument := new(proto.BitmexPerpetualInstrument)
		if err := msg.UnmarshalTo(instrument); nil != err {
			return nil, err
		}

		pair, err := currency.NewWithSymbolString(instrument.Symbol.Symbol)
		if err != nil {
			return nil, err
		}

		//timestampTs, err := strconv.ParseInt(instrument.Timestamp, 10, 64)
		//if err != nil {
		//	return nil, fmt.Errorf("could not parse Bitmex timestamp")
		//}

		instrumentProto := &proto.Instrument{
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			OpenInterest: fmt.Sprintf("%f", instrument.OpenInterest),
			FundingRate:  fmt.Sprintf("%f", instrument.FundingRate),
			Timestamp:    0,
			MarkPrice:    fmt.Sprintf("%f", instrument.MarkPrice),
			IndexPrice:   fmt.Sprintf("%f", instrument.FairPrice),
			LastPrice:    fmt.Sprintf("%f", instrument.LastPrice),
			TotalVolume:  fmt.Sprintf("%f", instrument.TotalVolume),
		}

		resp := &proto.ExchangePublicInstrumentResponse{
			Exchange: proto.EXCHANGE_NAME_BITMEX,
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Instrument: instrumentProto,
		}

		return resp, nil
	}
}

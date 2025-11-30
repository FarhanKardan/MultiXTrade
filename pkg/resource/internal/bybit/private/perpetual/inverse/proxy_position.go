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

	"google.golang.org/grpc"
	pb "google.golang.org/protobuf/proto"
)

type Position struct {
	cc            *grpc.ClientConn
	ctx           context.Context
	OpenPositions map[string]*proto.Position
}

func ProxyOpenPositions(ctx context.Context, cfg *config.ConfMap) *prxy.ClientRegistration {
	copyCtx, err := credentials.CopyContext(ctx)
	if err != nil {
		fmt.Println(err)
	}

	p := Position{OpenPositions: make(map[string]*proto.Position)}

	conn, err := grpc.Dial(cfg.Bybit.OrderBaseURL, grpc.WithInsecure())
	if err != nil {
		return nil
	}

	p.ctx = copyCtx
	p.cc = conn

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Bybit.Proxy.External, "proto.BybitPrivateInversePerpService",
			"Position", false),
		InputWrapper:  p.inputWrapper(),
		PreWrapper:    p.preWrapper(),
		OutputWrapper: p.outputWrapper(),
	}

	return client
}
func (p *Position) preWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		positions, err := p.GetPositions()
		if err != nil {
			return nil, err
		}

		for _, pos := range positions.Positions {
			pair, err := currency.NewWithSymbolString(pos.Symbol.Symbol)
			if err != nil {
				return nil, err
			}

			p.OpenPositions[pair.Raw()] = pos
		}

		openPositionsEvent := p.GetOpenPositionsEvent()
		return openPositionsEvent, nil
	}
}

func (p *Position) inputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		event := new(proto.ExchangePrivateRequest)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		return &proto.BybitPrivateInversePerpRequest{}, nil
	}
}

func (p *Position) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {

		pos := new(proto.BybitInversePerpPosition)
		if err := msg.UnmarshalTo(pos); nil != err {
			return nil, err
		}

		pair, err := currency.NewWithSymbolString(pos.Symbol.Symbol)
		if err != nil {
			return nil, err
		}

		var side proto.SIDE

		if pos.Side == "Buy" {
			side = proto.SIDE_BUY
		} else if pos.Side == "Sell" {
			side = proto.SIDE_SELL
		}

		_, ok := p.OpenPositions[pair.Raw()]
		if !ok {
			position := &proto.Position{
				Symbol: &proto.Pair{
					Symbol:    pair.Raw(),
					Delimiter: pair.Delimiter,
				},
				Size:          strconv.FormatInt(pos.Size, 10),
				Entry:         pos.EntryPrice,
				Side:          side,
				MarkPrice:     "0",
				LiqPrice:      pos.LiqPrice,
				UnrealizedPnl: fmt.Sprintf("%f", 0.0),
			}

			p.OpenPositions[pair.Raw()] = position
			openPositionsEvent := p.GetOpenPositionsEvent()

			return openPositionsEvent, nil
		}

		entryPrice, err := strconv.ParseFloat(pos.EntryPrice, 64)
		if err != nil {
			fmt.Println(err)
			return nil, err
		}

		if entryPrice == 0 {
			delete(p.OpenPositions, pair.Raw())
			openPositionsEvent := p.GetOpenPositionsEvent()

			return openPositionsEvent, nil
		}

		position := &proto.Position{
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Size:          strconv.FormatInt(pos.Size, 10),
			Entry:         pos.EntryPrice,
			Side:          side,
			MarkPrice:     "0",
			LiqPrice:      pos.LiqPrice,
			UnrealizedPnl: fmt.Sprintf("%f", 0.0),
		}

		p.OpenPositions[pair.Raw()] = position
		openPositionsEvent := p.GetOpenPositionsEvent()

		return openPositionsEvent, nil
	}
}

func (p *Position) GetOpenPositionsEvent() *proto.ExchangePrivateOpenPositionsResponse {
	var openPositions []*proto.Position
	for _, v := range p.OpenPositions {
		openPositions = append(openPositions, v)
	}

	openPositionsEvent := new(proto.ExchangePrivateOpenPositionsResponse)
	openPositionsEvent.OpenPositions = openPositions
	openPositionsEvent.Exchange = proto.EXCHANGE_NAME_BYBIT

	return openPositionsEvent
}

func (p *Position) GetPositions() (*proto.ExchangeHTTPGetPositionsResponse, error) {
	req := new(proto.ExchangeHTTPGetPositionsRequest)
	out := new(proto.ExchangeHTTPGetPositionsResponse)

	req.Exchange = proto.EXCHANGE_NAME_BYBIT

	err := p.cc.Invoke(p.ctx, "/proto.ExchangeHTTPService/GetPositions", req, out)
	if err != nil {
		return nil, err
	}

	return out, nil
}

package future

import (
	"context"
	"fmt"
	"strconv"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"

	"git.aping.dev/back-end/pkg/general/pkg/currency"

	"google.golang.org/grpc"

	prxy "git.aping.dev/back-end/pkg/general/pkg/proxy"
	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"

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

	conn, err := grpc.Dial(cfg.Binance.OrderBaseURL, grpc.WithInsecure())
	if err != nil {
		return nil
	}

	p.ctx = copyCtx
	p.cc = conn

	client := &prxy.ClientRegistration{
		Client: prxy.NewGrpcStreamClientContext(copyCtx, cfg.Binance.Proxy.External, "proto.BinancePrivateFutureService",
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

		return &proto.BinancePrivateFutureRequest{}, nil
	}
}

func (p *Position) outputWrapper() prxy.InputOutputWrapper {
	return func(msg prxy.ProtoBytes) (pb.Message, error) {
		event := new(proto.BinanceFuturePosition)
		if err := msg.UnmarshalTo(event); nil != err {
			return nil, err
		}

		pair, err := currency.NewWithSymbolString(event.Symbol.Symbol)
		if err != nil {
			return nil, err
		}

		var side proto.SIDE

		quantity, err := strconv.ParseFloat(event.PositionAmount, 64)
		if err != nil {
			return nil, err
		}

		if quantity > 0 {
			side = proto.SIDE_BUY
		} else if quantity < 0 {
			side = proto.SIDE_SELL
		}

		_, ok := p.OpenPositions[pair.Raw()]
		if !ok {
			positionEvent := &proto.Position{
				Symbol: &proto.Pair{
					Symbol:    pair.Raw(),
					Delimiter: pair.Delimiter,
				},
				Size:          event.PositionAmount,
				Side:          side,
				Entry:         event.EntryPrice,
				MarkPrice:     "0",
				UnrealizedPnl: event.UnrealizedPnl,
			}
			p.OpenPositions[pair.Raw()] = positionEvent
			openPositionsEvent := p.GetOpenPositionsEvent()

			return openPositionsEvent, nil
		}

		entryPrice, err := strconv.ParseFloat(event.EntryPrice, 64)
		if err != nil {
			fmt.Println(err)
			return nil, err
		}

		if entryPrice == 0 {
			delete(p.OpenPositions, pair.Raw())
			openPositionsEvent := p.GetOpenPositionsEvent()

			return openPositionsEvent, nil
		}

		positionEvent := &proto.Position{
			Symbol: &proto.Pair{
				Symbol:    pair.Raw(),
				Delimiter: pair.Delimiter,
			},
			Size:          event.PositionAmount,
			Side:          side,
			Entry:         event.EntryPrice,
			UnrealizedPnl: event.UnrealizedPnl,
		}

		p.OpenPositions[pair.Raw()] = positionEvent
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
	openPositionsEvent.Exchange = proto.EXCHANGE_NAME_BINANCE

	return openPositionsEvent
}

func (p *Position) GetPositions() (*proto.ExchangeHTTPGetPositionsResponse, error) {
	req := new(proto.ExchangeHTTPGetPositionsRequest)
	out := new(proto.ExchangeHTTPGetPositionsResponse)

	req.Exchange = proto.EXCHANGE_NAME_BINANCE

	err := p.cc.Invoke(p.ctx, "/proto.ExchangeHTTPService/GetPositions", req, out)
	if err != nil {
		return nil, err
	}

	return out, nil
}

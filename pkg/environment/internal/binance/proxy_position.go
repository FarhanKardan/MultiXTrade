package binance

import (
	"context"
	"fmt"
	"strconv"

	"git.aping.dev/back-end/pkg/environment/pkg/config"
	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"git.aping.dev/back-end/pkg/general/pkg/currency"
	"git.aping.dev/back-end/proto"
	"google.golang.org/grpc"
)

func HandlePositions(ctx context.Context, cfg *config.ConfMap) ([]*proto.Position, error) {
	var positions []*proto.Position

	conn, err := grpc.Dial(cfg.External, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("could not dialing grpc.server: %v", err)
	}

	copyCtx, _ := credentials.CopyContext(ctx)

	bybitReq := &proto.GetBinanceFAPIV1PositionRequest{}

	positionsResp := new(proto.GetBinanceFAPIV1PositionResponse)
	err = conn.Invoke(copyCtx, "/proto.BinanceHTTPService/GetBinanceFAPIV1Positions", bybitReq, positionsResp)
	if err != nil {
		return nil, err
	}

	for _, position := range positionsResp.Positions {
		entryPrice, err := strconv.ParseFloat(position.EntryPrice, 64)
		if err != nil {
			continue
		}

		if entryPrice != 0 {
			var side proto.SIDE

			quantity, err := strconv.ParseFloat(position.PositionAmt, 64)
			if err != nil {
				continue
			}

			if quantity > 0 {
				side = proto.SIDE_BUY
			} else if quantity < 0 {
				side = proto.SIDE_SELL
			}

			pair, err := currency.NewWithSymbolString(position.Symbol)
			if err != nil {
				return nil, err
			}

			positionResp := &proto.Position{
				Symbol: &proto.Pair{
					Symbol:    pair.Raw(),
					Delimiter: pair.Delimiter,
				},
				Size:          position.PositionAmt,
				Entry:         position.EntryPrice,
				Side:          side,
				MarkPrice:     "0",
				LiqPrice:      position.LiquidationPrice,
				UnrealizedPnl: position.UnRealizedProfit,
			}

			positions = append(positions, positionResp)
		}
	}

	return positions, nil
}

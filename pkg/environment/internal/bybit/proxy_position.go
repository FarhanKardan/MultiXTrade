package bybit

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

	bybitReq := &proto.GetBybitV2PrivatePositionListRequest{}

	positionsResp := new(proto.GetBybitV2PrivatePositionListResponse)
	err = conn.Invoke(copyCtx, "/proto.BybitHTTPService/GetBybitV2PrivatePositionList", bybitReq, positionsResp)
	if err != nil {
		return nil, err
	}

	for _, position := range positionsResp.Result {
		entryPrice, err := strconv.ParseFloat(position.Data.EntryPrice, 64)
		if err != nil {
			continue
		}

		if entryPrice != 0 {
			var side proto.SIDE

			if position.Data.Side == "Buy" {
				side = proto.SIDE_BUY
			} else if position.Data.Side == "Sell" {
				side = proto.SIDE_SELL
			}

			pair, err := currency.NewWithSymbolString(position.Data.Symbol)
			if err != nil {
				return nil, err
			}

			positionResp := &proto.Position{
				Symbol: &proto.Pair{
					Symbol:    pair.Raw(),
					Delimiter: pair.Delimiter,
				},
				Size:          strconv.FormatInt(position.Data.Size, 10),
				Entry:         position.Data.EntryPrice,
				Side:          side,
				MarkPrice:     "0",
				LiqPrice:      position.Data.LiqPrice,
				UnrealizedPnl: fmt.Sprintf("%f", position.Data.UnrealisedPnl),
			}

			positions = append(positions, positionResp)
		}
	}

	return positions, nil
}

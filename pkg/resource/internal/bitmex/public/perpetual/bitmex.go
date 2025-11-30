package perpetual

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"git.aping.dev/back-end/proto"
	"github.com/desertbit/timer"
	"github.com/gobwas/ws/wsutil"
	"github.com/gorilla/websocket"
)

type EventAction string

const (
	EventActionPartial EventAction = "partial"
	EventActionUpdate  EventAction = "update"
	EventActionInsert  EventAction = "insert"
	EventActionDelete  EventAction = "delete"
	RecordTypeBids                 = "Buy"
	RecordTypeAsks                 = "Sell"
	PONG                           = "pong"
)

type Service struct {
	ctx context.Context
	proto.UnimplementedBitmexPublicPerpetualServiceServer
}

func NewService(ctx context.Context) *Service {
	return &Service{ctx: ctx}
}

func PairToString(pair *proto.Pair) string {
	s := strings.Split(pair.Symbol, pair.Delimiter)
	symbol := fmt.Sprintf("%s%s", s[0], s[1])
	return strings.ToUpper(symbol)
}

func KeepAlive(wg *sync.WaitGroup, conn *websocket.Conn, interval time.Duration) (*timer.Timer, error) {
	heartbeat := timer.NewTimer(2 * interval)
	ticker := time.NewTicker(interval)

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-heartbeat.C
		ticker.Stop()
		err := conn.Close()
		if err != nil {
			return
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			<-ticker.C
			if err := wsutil.WriteClientText(conn.UnderlyingConn(), []byte(`ping`)); err != nil {
				fmt.Println(err)
			}
		}
	}()

	return heartbeat, nil
}

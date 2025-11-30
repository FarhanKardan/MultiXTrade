package inverse

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"git.aping.dev/back-end/proto"
	"github.com/gobwas/ws/wsutil"
)

type Service struct {
	ctx context.Context
	proto.UnimplementedBybitPublicInversePerpServiceServer
}

func PairToString(pair *proto.Pair) string {
	s := strings.Split(pair.Symbol, pair.Delimiter)
	symbol := fmt.Sprintf("%s%s", s[0], s[1])
	return strings.ToUpper(symbol)
}

func StringToPair(pair string) *proto.Pair {
	return &proto.Pair{
		Symbol:    fmt.Sprintf("%s-%s", pair[0:3], pair[3:]),
		Delimiter: "-",
	}
}

func KeepAlive(conn net.Conn) {
	ticker := time.NewTicker(time.Second * 30)
	for {
		<-ticker.C
		if err := wsutil.WriteClientText(conn, []byte(`{"op":"ping"}`)); err != nil {
			log.Println(err)
			return
		}
	}
}

func NewService(ctx context.Context) *Service {
	return &Service{ctx: ctx}
}

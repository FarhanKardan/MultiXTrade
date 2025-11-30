package future

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/tidwall/gjson"

	"git.aping.dev/back-end/proto"
)

type Service struct {
	ctx context.Context
	proto.UnimplementedBinancePublicFutureServiceServer
}

func NewService(ctx context.Context) *Service {
	return &Service{ctx: ctx}
}

func ExtendListenKeyTimeout(apiKey string) error {
	req, err := http.NewRequest(http.MethodPut, "https://fapi.binance.com/fapi/v1/listenKey", nil)
	if nil != err {
		return err
	}

	req.Header.Set("X-MBX-APIKEY", apiKey)

	client := http.Client{
		Timeout: time.Duration(time.Second * 15),
	}

	resp, err := client.Do(req)
	if nil != err {
		return err
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			fmt.Println(err)
			return
		}
	}(resp.Body)

	return nil
}

func CreateListenKey(apiKey string) (string, error) {
	client := http.Client{
		Timeout: time.Duration(time.Second * 10),
	}
	req, err := http.NewRequest(http.MethodPost, "https://fapi.binance.com/fapi/v1/listenKey", nil)
	if nil != err {
		return "", err
	}
	req.Header.Set("X-MBX-APIKEY", apiKey)
	resp, err := client.Do(req)
	if nil != err {
		return "", err
	}

	body, err := io.ReadAll(resp.Body)
	if nil != err {
		return "", err
	}
	if err := resp.Body.Close(); nil != err {
		return "", err
	}

	return gjson.GetBytes(body, "listenKey").String(), nil
}

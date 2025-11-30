package future

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/tidwall/gjson"

	"git.aping.dev/back-end/pkg/resource/pkg/config"
	"git.aping.dev/back-end/proto"
)

type Service struct {
	ctx context.Context
	cfg *config.ConfMap
	proto.UnimplementedBinancePrivateFutureServiceServer
}

func extendListenKeyTimeout(apiKey string) error {
	req, err := http.NewRequest(http.MethodPut, "https://fapi.binance.com/fapi/v1/listenKey", nil)
	if nil != err {
		return err
	}

	req.Header.Set("X-MBX-APIKEY", apiKey)

	client := http.Client{
		Timeout: time.Duration(time.Second * 15),
	}
	if proxyURL := os.Getenv("HTTP_PROXY"); proxyURL != "" {
		proxy, err := url.Parse(proxyURL)
		if err != nil {
			return err
		}
		client.Transport = &http.Transport{
			Proxy: http.ProxyURL(proxy),
		}
	}

	resp, err := client.Do(req)
	if nil != err {
		return err
	}
	defer resp.Body.Close()

	return nil
}

func createListenKey(apiKey string) (string, error) {
	client := http.Client{
		Timeout: time.Duration(time.Second * 10),
	}
	if proxyURL := os.Getenv("HTTP_PROXY"); proxyURL != "" {
		proxy, err := url.Parse(proxyURL)
		if err != nil {
			return "", err
		}
		client.Transport = &http.Transport{
			Proxy: http.ProxyURL(proxy),
		}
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

func stringToPair(pair string) *proto.Pair {
	return &proto.Pair{
		Symbol:    fmt.Sprintf("%s-%s", pair[0:3], pair[3:]),
		Delimiter: "-",
	}
}

func NewService(ctx context.Context, cfg *config.ConfMap) *Service {
	return &Service{ctx: ctx, cfg: cfg}
}

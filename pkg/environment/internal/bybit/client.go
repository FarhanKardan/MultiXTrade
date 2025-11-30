// Package bybit Implements bybit exchange rest logic
package bybit

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/ioutil"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"git.aping.dev/back-end/pkg/general/pkg/credentials"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Client struct {
	url.URL

	Key    string
	Secret string
}

// NewClient a new http client
func NewClient(host, path string) *Client {
	c := &Client{
		URL: url.URL{
			Scheme: "https",
			Host:   host,
			Path:   path,
		},
	}
	return c
}

// Request a new http request with server rest client
func (s *Server) Request(method, uri string, pbreq proto.Message, creds *credentials.UserCredentials) ([]byte, error) {
	// https://bybit-exchange.github.io/docs/inverse/#t-authenticationparameters

	log.Printf("INFO - Authorizing via API key")
	params := make(map[string]interface{})
	pbreq.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if v.String() != "" {
			params[fd.TextName()] = v.String()
		}
		return true
	})

	apiKey := creds.APIKey
	secret := creds.APISecret
	timestamp := time.Now().UnixNano()/1e6 + s.serverTimeOffset
	params["timestamp"] = timestamp
	params["api_key"] = apiKey
	vals := url.Values{}
	for k := range params {
		vals.Add(k, fmt.Sprintf("%v", params[k]))
	}
	queryString := vals.Encode()
	si, err := signHmac(secret, queryString)
	if err != nil {
		return nil, errors.Wrap(err, "can't generate signature")
	}
	vals.Add("sign", si)
	queryString = vals.Encode()

	log.Printf("INFO - Query String %q", queryString)

	params["sign"] = si
	u, err := s.client.URL.Parse(uri)
	if err != nil {
		return nil, errors.Wrapf(err, "can't parse (uri = %q)", uri)
	}

	var httpreq *http.Request
	switch method {
	case http.MethodGet:
		u.RawQuery = queryString
		log.Printf("INFO - Requesting %q", u.String())
		httpreq, err = http.NewRequest(method, u.String(), nil)
		if err != nil {
			return nil, errors.Wrap(err, "can't make new get request")
		}
	case http.MethodPost:
		jsonOutput, err := json.Marshal(params)
		if err != nil {
			return nil, errors.Wrap(err, "can't marshal parameters to json")

		}
		log.Printf("INFO - Requesting %q", u.String())
		httpreq, err = http.NewRequest(method, u.String(), bytes.NewBuffer(jsonOutput))
		if err != nil {
			return nil, errors.Wrap(err, "can't make new post request")
		}
		httpreq.Header.Set("content-type", "application/json")
	default:
		return nil, errors.Wrapf(err, "unknown http method : %v", method)
	}

	// Set http request headers
	httpreq.Header.Set("accept", "application/json")
	httpreq.Header.Set("user-agent", "Jpro")

	resp, err := http.DefaultClient.Do(httpreq)
	if err != nil {
		return nil, errors.Wrap(err, "can't do the request")
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			return
		}
	}(resp.Body)

	resBody, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		return nil, errors.Wrap(err, "cant read response body")
	}

	fmt.Println(string(resBody))

	return resBody, err

}

// Gets the current time from bybit server , we use it to calculate the offset between local and server time
// https://bybit-exchange.github.io/docs/inverse/#t-servertime
func getTimeNow(client *Client) (int64, error) {
	u, err := client.URL.Parse(timeNow)
	if err != nil {
		return 0, errors.Wrapf(err, "can't parse (uri = time_now)")
	}
	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, errors.Wrap(err, "can't make new request for bybit time sync")
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, errors.Wrap(err, "can't do time_now request for bybit time sync")
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			return
		}
	}(response.Body)
	resp, err := ioutil.ReadAll(response.Body)
	if err != nil {
		return 0, errors.Wrap(err, "can't do read time_now response for bybit time sync")
	}
	tn := struct {
		TimeNow string `json:"time_now"`
	}{}
	err = json.Unmarshal(resp, &tn)
	if err != nil {
		return 0, errors.Wrap(err, "can't unmarshal time_now json response for bybit time sync")
	}
	t, err := strconv.ParseFloat(tn.TimeNow, 64)
	if err != nil {
		return 0, errors.Wrap(err, "can't parse time_now json as a float for bybit time sync")
	}
	timeNow := int64(t * 1000)
	return timeNow, nil
}

// Signs a message string with hmac sha256
func signHmac(secret, msg string) (string, error) {
	sig := hmac.New(sha256.New, []byte(secret))
	sig.Write([]byte(msg))
	signature := hex.EncodeToString(sig.Sum(nil))
	return signature, nil
}

// Implements bitmex exchange rest logic
package bitmex

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Client struct {
	url.URL

	Key    string
	Secret string
}

// NewClient Creates a new http client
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

// Auth Adds api key and secret to the client struct
func (c *Client) Auth(key, secret string) *Client {
	c.Key = key
	c.Secret = secret
	return c
}

// Request Marshals pb request to json, composes an http request
func Request(client Client, method, uri string, pbreq protoreflect.ProtoMessage) (*http.Request, []byte, error) {
	var jBytes []byte
	var err error
	if pbreq != nil {
		var o protojson.MarshalOptions
		o.AllowPartial = true
		o.EmitUnpopulated = false
		jBytes, err = o.Marshal(pbreq)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "can't marshal json")
		}
	}
	u, err := client.URL.Parse(uri)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "can't parse (uri = %q)", uri)
	}

	log.Printf("INFO - Requesting %q", u.String())
	httpreq, err := http.NewRequest(method, u.String(), bytes.NewReader(jBytes))
	if err != nil {
		return nil, nil, errors.Wrap(err, "can't make new request")
	}
	// Set http request headers
	httpreq.Header.Set("content-type", "application/json")
	httpreq.Header.Set("accept", "application/json")
	httpreq.Header.Set("user-agent", "Jpro")

	return httpreq, jBytes, nil
}

// Do Fires a request to the exchange server
func Do(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, errors.Wrap(err, "can't do request")
	}
	defer resp.Body.Close()
	return resp, nil
}

// Check for validity of the response and ratelimit headers
func Check(resp *http.Response, remaining, reset string) error {
	// remaining: your remaining requests for current endpoint
	// reset: the timestamp indicating when your request limit resets if you have exceeded your rate limit
	rmn, err := strconv.Atoi(resp.Header.Get(remaining))
	if err != nil {
		return errors.Wrapf(err, "can't convert string (%s) to int", resp.Header.Get(remaining))
	} else if rmn < 1 {
		rst, err := strconv.ParseInt(resp.Header.Get(reset), 10, 64)
		if err != nil {
			return errors.Wrapf(err, "can't convert string (%s) to int", resp.Header.Get(remaining))
		}
		log.Printf("INFO - Wait %s until rate limit resets", time.Until(time.Unix(int64(rst), 0)).String())
		time.Sleep(time.Until(time.Unix(int64(rst), 0)))
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode > http.StatusIMUsed {
		return errors.Errorf("status %v", resp.Status)
	}

	return nil
}

// Scan Reads an http response and retruns its contents
func Scan(resp io.Reader) ([]byte, error) {
	var out []byte
	buf := make([]byte, 0, bufio.MaxScanTokenSize)

	s := bufio.NewScanner(resp)
	s.Buffer(buf, bufio.MaxScanTokenSize*16)
	for s.Scan() {
		out = s.Bytes()
	}
	if err := s.Err(); err != nil {
		return nil, errors.Wrap(err, "can't scan response body")
	}

	return out, nil
}

// SignHmac Signs a message string with hmac sha256
func SignHmac(secret, msg string) (string, error) {
	h := hmac.New(sha256.New, []byte(secret))
	if _, err := h.Write([]byte(msg)); err != nil {
		return "", errors.Wrapf(err, "can't write encrypted data")
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}

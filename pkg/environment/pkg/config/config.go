package config

import (
	"context"
	"errors"
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

type ContextKey int

const (
	ConfMapContext ContextKey = iota
)

type ConfMap struct {
	Host     string `yaml:"host"`
	Port     int64  `yaml:"port"`
	External string `yaml:"external"`
}

func LoadFromReader(reader io.Reader) (*ConfMap, error) {
	cfg := new(ConfMap)
	if err := yaml.NewDecoder(reader).Decode(&cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func Loadfile(filename string) (*ConfMap, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	cfg, err := LoadFromReader(f)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

func FromContext(ctx context.Context) (*ConfMap, error) {
	configValue, ok := ctx.Value(ConfMapContext).(*ConfMap)
	if ok {
		return configValue, nil
	}
	return nil, errors.New("could not find cfg from context")
}

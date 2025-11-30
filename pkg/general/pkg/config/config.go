package config

import (
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

type ConfMap struct {
	Environment string       `yaml:"env"`
	Databse     ConfDatabase `yaml:"database"`
}

type ConfDatabase struct {
	Host string `yaml:"host"`
	Port uint32 `yaml:"port"`
	User string `yaml:"user"`
	Pass string `yaml:"pass"`
	Name string `yaml:"name"`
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

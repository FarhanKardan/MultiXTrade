package model

import (
	"net"
)

type Streamer struct {
	input   net.Conn
	outputs []net.Conn
}

func (s Streamer) UseInput(input net.Conn) Streamer {
	s.input = input

	return s
}

func (s Streamer) AppendOutput(output net.Conn) Streamer {
	s.outputs = append(s.outputs, output)

	return s
}

func (s Streamer) Build() (Streamer, error) {
	// add any final checks to make sure that the Stream s has all what it needs,
	// return error otherwise
	return s, nil
}

func (s Streamer) closeInputConnection() error {
	// TODO: add close input connection
	return nil
}

func (s Streamer) closeOutputConnections() error {
	// TODO: close all output connections
	return nil
}

func NewStreamer() Streamer {
	return Streamer{}
}

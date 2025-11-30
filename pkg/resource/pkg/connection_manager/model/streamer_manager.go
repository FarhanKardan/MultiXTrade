package model

import (
	"io"

	"github.com/gobwas/ws"
)

type StreamerManager struct {
	id       string
	streamer Streamer
}

func NewStreamerManager(id string, streamer Streamer) StreamerManager {
	return StreamerManager{
		id:       id,
		streamer: streamer,
	}
}

func (sm StreamerManager) Exec() {
	for {
		header, err := ws.ReadHeader(sm.streamer.input)
		if err != nil {
			break
		}

		payload := make([]byte, header.Length)
		_, err = io.ReadFull(sm.streamer.input, payload)
		if err != nil {
			break
		}

		if header.Masked {
			ws.Cipher(payload, header.Mask, 0)
		}

		for _, output := range sm.streamer.outputs {
			if _, err := output.Write(payload); nil != err {
				continue
			}
		}

		if header.OpCode == ws.OpClose {
			break
		}
	}

	if err := sm.streamer.closeInputConnection(); nil != err {
		return
	}

	if err := sm.streamer.closeOutputConnections(); nil != err {
		return
	}
}

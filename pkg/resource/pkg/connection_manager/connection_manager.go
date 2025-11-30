package connectionmanager

import (
	"net"
	"sync"

	"github.com/rs/zerolog"
)

// Init is the constructor for Connman.
func Init(logger *zerolog.Logger) Connman {
	return Connman{
		logger: logger,
		conns: connections{
			connectionsRWMutex: sync.RWMutex{},
			connections:        make(map[string]net.Conn),
		},
	}
}

// Connman holds what its associated methods will need.
type Connman struct {
	conns  connections
	logger *zerolog.Logger
}

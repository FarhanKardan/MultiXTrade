package connectionmanager

import (
	"net"
	"sync"
)

type connections struct {
	connectionsRWMutex sync.RWMutex
	connections        map[string]net.Conn
}

func (c *connections) get(key string) (conn net.Conn, exists bool) {
	c.connectionsRWMutex.RLock()
	defer c.connectionsRWMutex.RUnlock()
	conn, exists = c.connections[key]
	return
}

func (c *connections) set(connectionID string, connection net.Conn) {
	c.connectionsRWMutex.Lock()
	defer c.connectionsRWMutex.Unlock()
	c.connections[connectionID] = connection
}

func (c *connections) dispose(connectionID string) {
	c.connectionsRWMutex.Lock()
	defer c.connectionsRWMutex.Unlock()
	delete(c.connections, connectionID)
}

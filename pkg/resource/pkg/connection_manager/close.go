package connectionmanager

import (
	"fmt"
	"net"

	"github.com/gobwas/ws"
	"github.com/rs/zerolog"
)

func closeConnection(logger *zerolog.Logger, conn net.Conn) error {

	logger.Log().Str("operation", "closing_connection").Str("stage", "before").Msg("closing connection")
	header := ws.Header{
		OpCode: ws.OpClose,
	}

	logger.Log().Str("operation", "sending_connection_closure_header").Str("stage", "before").Msg("sending connection closure request header")

	err := ws.WriteHeader(conn, header)
	if nil != err {
		logger.Log().Str("operation", "sending_connection_closure_header").Str("stage", "error").Err(err).Msg("failed sending connection closure request header")
		return err
	}
	logger.Log().Str("operation", "sending_connection_closure_header").Str("stage", "done").Msg("successfully sent connection closure request header")
	logger.Log().Str("operation", "sending_connection_closure_payload").Str("stage", "before").Msg("sending connection closure request payload")
	_, err = conn.Write([]byte("bye!"))
	if nil != err {
		logger.Log().Str("operation", "sending_connection_closure_payload").Str("stage", "error").Err(err).Msg("failed sending connection closure request payload")
		return err
	}
	logger.Log().Str("operation", "sending_connection_closure_payload").Str("stage", "done").Msg("successfully sent connection closure request payload")
	logger.Log().Str("operation", "closing_underlying_connection").Str("stage", "before").Msg("closing underlying connection")
	if err := conn.Close(); nil != err {
		logger.Log().Str("operation", "closing_underlying_connection").Str("stage", "error").Err(err).Msg("failed closing underlying connection")
		return err
	}
	logger.Log().Str("operation", "closing_underlying_connection").Str("stage", "done").Msg("successfully closed underlying connection")
	logger.Log().Str("operation", "closing_connection").Str("stage", "done").Msg("successfully closed connection")
	return nil
}

// CloseConnectionByID closes a connection by its ID.
// If a connection with specified ID does not exist,
// returns a NotFound error.
func (cm *Connman) CloseConnectionByID(connectionID string) error {
	conn, exists := cm.conns.get(connectionID)
	if !exists {
		return fmt.Errorf("connection with ID %s does not exist", connectionID)
	}
	connLogger := cm.logger.With().Str("connection_id", connectionID).Logger()
	err := closeConnection(&connLogger, conn)
	if nil != err {
		return err
	}
	connLogger.Log().Str("operation", "remove_from_store").Str("stage", "before").Msg("removing connection from connections store")
	cm.conns.dispose(connectionID)
	connLogger.Log().Str("operation", "remove_from_store").Str("stage", "done").Msg("connection removed from connections store")
	return nil
}

// CloseConnections closes all the connections.
// Returns non-nil error if there was any underlying
// issues during closure.
func (cm *Connman) CloseConnections() error {
	for connectionID, conn := range cm.conns.connections {
		connLogger := cm.logger.With().Str("connection_id", connectionID).Logger()
		if err := closeConnection(&connLogger, conn); nil != err {
			return err
		}
		connLogger.Log().Str("operation", "remove_from_store").Str("stage", "before").Msg("removing connection from connections store")
		cm.conns.dispose(connectionID)
		connLogger.Log().Str("operation", "remove_from_store").Str("stage", "done").Msg("connection removed from connections store")
	}
	return nil
}

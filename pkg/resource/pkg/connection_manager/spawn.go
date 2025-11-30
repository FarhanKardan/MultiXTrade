package connectionmanager

import (
	"context"
	"io"
	"time"

	"github.com/gobwas/ws"
	"github.com/rs/zerolog"
	"github.com/segmentio/ksuid"
)

const DialTimeoutInSeconds uint64 = 10

func onStatusErrorFactory(logger *zerolog.Logger) func(status int, reason []byte, resp io.Reader) {
	return func(status int, reason []byte, resp io.Reader) {
		logger.Log().Msg("encountered server status error")
		logger.Log().Str("operation", "reading_error_response").Str("stage", "before").Msg("reading received error status response")
		buffer, err := io.ReadAll(resp)
		if nil != err {
			logger.Log().Str("operation", "reading_error_response").Str("stage", "error").Err(err).Msg("failed reading received error status response")
			return
		}
		logger.Log().Str("operation", "reading_error_response").Str("stage", "done").Msg("successfully read received error status response")
		logger.Log().Int("status_code", status).Str("message", string(reason)).Str("response_data", string(buffer))
	}
}

// SpawnConnection spawns a new connection
// and returns its ID (with nil error) on success.
// Otherwise, and empty ID is returned along with the error.
func (cm *Connman) SpawnConnection() (string, error) {
	connectionID := ksuid.New().String()
	connLogger := cm.logger.With().Str("connection_id", connectionID).Logger()
	connLogger.Log().Str("operation", "dialer_instantiation").Str("stage", "before").Msg("instantiating dialer")
	dialer := ws.Dialer{
		Protocols:       ws.DefaultDialer.Protocols,
		Timeout:         time.Duration(time.Duration(DialTimeoutInSeconds) * time.Second),
		OnStatusError:   onStatusErrorFactory(&connLogger),
		TLSConfig:       ws.DefaultDialer.TLSConfig,
		WriteBufferSize: ws.DefaultDialer.WriteBufferSize,
		ReadBufferSize:  ws.DefaultDialer.ReadBufferSize,
		Header:          ws.DefaultDialer.Header,
		OnHeader:        ws.DefaultDialer.OnHeader,
		NetDial:         ws.DefaultDialer.NetDial,
		Extensions:      ws.DefaultDialer.Extensions,
		TLSClient:       ws.DefaultDialer.TLSClient,
		WrapConn:        ws.DefaultDialer.WrapConn,
	}
	connLogger.Log().Str("operation", "dialer_instantiation").Str("stage", "done").Msg("dialer instantiated")

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	connLogger.Log().Str("operation", "binance_connection").Str("stage", "before").Msg("connecting to Binance")
	start := time.Now()
	conn, reader, _, err := dialer.Dial(ctx, "wss://stream.binance.com:9443/ws/btcusdt@trade")
	if nil != err {
		connLogger.Log().Str("operation", "binance_connection").Str("stage", "error").Err(err).Msg("failed connecting to Binance")
		return "", err
	}
	connLogger.Log().Str("operation", "binance_connection").Str("stage", "done").Dur("duration", time.Since(start)).Msg("connected to Binance")

	connLogger.Log().Str("operation", "storing_connection").Str("stage", "before").Msg("adding connection to list of connections")
	start = time.Now()
	cm.conns.set(connectionID, conn)
	connLogger.Log().Str("operation", "storing_connection").Str("stage", "done").Dur("duration", time.Since(start)).Msg("connection added")

	connLogger.Log().Str("operation", "binance_connection_initial_frame_check").Str("stage", "before").Msg("checking initial Binance received  from binance")
	if nil != reader {
		connLogger.Log().Str("operation", "binance_connection_initial_frame_check").Str("stage", "before_read").Msg("reading initial Binance response")
		out, err := io.ReadAll(reader)
		if nil != err {
			connLogger.Log().Str("operation", "binance_connection_initial_frame_check").Str("stage", "error").Err(err).Msg("failed reading initial Binance response")
			return "", err
		}
		connLogger.Log().Str("operation", "binance_connection_initial_frame_check").Str("stage", "read").Str("data", string(out)).Msg("initial Binance response read")
	}
	connLogger.Log().Str("operation", "binance_connection_initial_frame_check").Str("stage", "done").Msg("initial Binance response checked")

	connLogger.Log().Str("operation", "connection_data_transfer").Str("stage", "before").Msg("entering main connection loop")
	go func() {
		for {
			connLogger.Log().Str("operation", "reading_received_header").Str("stage", "before").Msg("reading received header")
			header, err := ws.ReadHeader(conn)
			if err != nil {
				connLogger.Log().Str("operation", "reading_received_header").Str("stage", "error").Err(err).Msg("failed reading received header")
				break
			}
			connLogger.Log().Str("operation", "reading_received_header").Str("stage", "done").Msg("successfully read received header")

			connLogger.Log().Str("operation", "reading_received_payload").Str("stage", "before").Msg("reading received payload")
			payload := make([]byte, header.Length)
			_, err = io.ReadFull(conn, payload)
			if err != nil {
				connLogger.Log().Str("operation", "reading_received_payload").Str("stage", "error").Err(err).Msg("failed reading received payload")
				break
			}
			connLogger.Log().Str("operation", "reading_received_payload").Str("stage", "done").Msg("successfully read received payload")

			connLogger.Log().Str("operation", "checking_masked_payload").Str("stage", "before").Msg("checking payload is masked")
			if header.Masked {
				connLogger.Log().Str("operation", "checking_masked_payload").Str("stage", "masked").Msg("payload is masked")
				connLogger.Log().Str("operation", "unmasking_payload").Str("stage", "before").Msg("unmasking payload")
				ws.Cipher(payload, header.Mask, 0)
				connLogger.Log().Str("operation", "unmasking_payload").Str("stage", "done").Msg("payload unmasked")
			}

			connLogger.Log().Str("payload", string(payload)).Msg("message payload data")

			connLogger.Log().Str("operation", "checking_server_operation_code").Str("stage", "before").Msg("checking server operation code")
			if header.OpCode == ws.OpClose {
				connLogger.Log().Str("operation", "checking_server_operation_code").Str("stage", "closing").Msg("server wants closing the connection")
				break
			}
		}
	}()
	return connectionID, nil
}

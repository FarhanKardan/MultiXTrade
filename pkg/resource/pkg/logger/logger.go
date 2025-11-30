package logger

import (
	"io"
	"time"

	"github.com/rs/zerolog"
)

// CreateLogger instantiate a logger instance with
// configured parameters and returns in if successful.
func CreateLogger(writable io.Writer) (logger zerolog.Logger) {
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	zerolog.DurationFieldUnit = time.Nanosecond
	logger = zerolog.New(writable).With().Timestamp().Logger().Level(zerolog.TraceLevel)

	return
}

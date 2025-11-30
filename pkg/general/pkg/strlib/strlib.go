package strlib

import (
	"strconv"
	"time"
)

// FormatTimestamp formats a time into Unix timestamp in milliseconds, as requested by Binance.
func FormatTimestamp(t time.Time) int64 {
	return t.UnixNano() / int64(time.Millisecond)
}

func CurrentTimestamp() int64 {
	return FormatTimestamp(time.Now())
}

func CurrentTimestampString() string {
	return strconv.Itoa(int(CurrentTimestamp()))
}

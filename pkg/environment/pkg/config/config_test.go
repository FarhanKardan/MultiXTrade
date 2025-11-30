package config

import (
	"github.com/smartystreets/goconvey/convey"
	"strings"
	"testing"
)

func TestLoadEnvironmentConfig(t *testing.T) {
	t.Parallel()
	convey.Convey("Test Load Config", t, func() {
		var exampleTestFile string = `
    host: aping.dev
    binance:
      api_base_url: https://testnet.binance.vision`
		reader := strings.NewReader(exampleTestFile)
		cfg, err := LoadFromReader(reader)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cfg.Host, convey.ShouldEqual, "aping.dev")
	})
}

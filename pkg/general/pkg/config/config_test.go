package config

import (
	"strings"
	"testing"

	"github.com/smartystreets/goconvey/convey"
)

func TestLoadGeneralConfig(t *testing.T) {
	t.Parallel()
	convey.Convey("Test Load Config", t, func() {
		var exampleTestFile string = `
    # This can be [dev|debug|prod]
    env: dev 

    # This can be for mysql database for example
    database:
      host: 0.0.0.0
      port: 3306
      user: root
      pass: super-secure-password
      name: name`
		reader := strings.NewReader(exampleTestFile)
		cfg, err := LoadFromReader(reader)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cfg.Environment, convey.ShouldEqual, "dev")
		convey.So(cfg.Databse.Host, convey.ShouldEqual, "0.0.0.0")
		convey.So(cfg.Databse.Port, convey.ShouldEqual, 3306)
		convey.So(cfg.Databse.User, convey.ShouldEqual, "root")
		convey.So(cfg.Databse.Pass, convey.ShouldEqual, "super-secure-password")
		convey.So(cfg.Databse.Name, convey.ShouldEqual, "name")
	})
}

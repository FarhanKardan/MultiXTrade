export ROOT=$(realpath $(dir $(firstword $(MAKEFILE_LIST))))
export BIN=$(ROOT)/bin
export GOBIN?=$(BIN)
export GO=$(shell which go)
export BUILD=cd $(ROOT) && $(GO) install -v -ldflags "-s"
export CGO_ENABLED=1
export CONVEYCMD=$(GOBIN)/goconvey
export PROTO_OUT=$(ROOT)

# Linter configurations
export LINTER=$(GOBIN)/golangci-lint
export LINTERCMD=run --no-config -v \
	--print-linter-name \
	--skip-files ".*.gen.go" \
	--skip-files ".*_test.go" \
	--sort-results \
	--disable-all \
	--enable=structcheck \
	--enable=deadcode \
	--enable=gocyclo \
	--enable=ineffassign \
	--enable=revive \
	--enable=goimports \
	--enable=errcheck \
	--enable=varcheck \
	--enable=goconst \
	--enable=megacheck \
	--enable=misspell \
	--enable=unused \
	--enable=typecheck \
	--enable=staticcheck \
	--enable=govet \
	--enable=gosimple

all:
	$(BUILD) ./cmd/...

vendor:
	$(call go-git-config)
	$(GO) mod vendor && $(GO) mod download

# With the help of the command below
# we can get any packages from git.tradingclub.app with ssh authentication
#
# git config \
#   --global \
#   url."git@git.tradingclub.app".insteadOf \
#   "https://git.tradingclub.app"
#
# You can find a good article here with more details
# https://git.aping.dev/back-end/-/wikis/Go-Modules-with-Private-Git-Repositories
#
# We should use `make get pkg={pkg_url}` command to get our private package
#
get pkg:
	$(call go-git-config)
	GOPRIVATE=$(pkg) $(GO) get -v $(pkg)

define go-git-config
	git config --global url."git@git.tradingclub.app:".insteadOf "https://git.tradingclub.app/"
endef

# lint runs vet plus a number of other checkers, it is more comprehensive, but louder
lint:
	@LINTER_BIN=$$(command -v $(LINTER)) || { echo "golangci-lint command not found! Installing..." && $(MAKE) install-metalinter; };
	@$(GO) list -f '{{.Dir}}' ./... | grep -v /vendor/ \
		| xargs $(LINTER) $(LINTERCMD) ./pkg/...; if [ $$? -eq 1 ]; then \
			echo ""; \
			echo "Lint found suspicious constructs. Please check the reported constructs"; \
			echo "and fix them if necessary before submitting the code for reviewal."; \
		fi

# for ci jobs, runs lint against the changed packages in the commit
ci-lint:
	@$(shell which golangci-lint) $(LINTERCMD) --deadline 10m ./...

# Check if golangci-lint not exists, then install it
install-metalinter:
	@$(GO) get -v github.com/golangci/golangci-lint/cmd/golangci-lint@v1.41.1
	@$(GO) install -v github.com/golangci/golangci-lint/cmd/golangci-lint@v1.41.1

server:
	@$(GO) run ./cmd/main.go

environment:
	@$(GO) run pkg/environment/cmd/*.go
.PHONY: environment

resource:
	@$(GO) run pkg/resource/cmd/*.go
.PHONY: resource

install-protoc:
	$(GO) get -u github.com/golang/protobuf/{proto,protoc-gen-go}
	$(GO) get -u google.golang.org/grpc

submodule:
	git submodule update --init --remote --merge
.PHONY: submodule

proto:
		@protoc \
			-Iprotofiles/coresystem \
			--go_out=${PROTO_OUT} \
			--go-grpc_out=${PROTO_OUT} \
			protofiles/coresystem/general/*.proto
		@protoc \
			-Iprotofiles/coresystem \
			--go_out=${PROTO_OUT} \
			--go-grpc_out=${PROTO_OUT} \
			protofiles/coresystem/environment/*.proto
		@protoc \
			-Iprotofiles/coresystem \
			--go_out=${PROTO_OUT} \
			--go-grpc_out=${PROTO_OUT} \
			protofiles/coresystem/resource/*.proto
.PHONY: proto

docker:
	buf generate protofiles

test:
	$(GO) test ./... -v -race

convey:
	@GOCONVEY_BIN=$$(command -v $(CONVEYCMD)) || { echo "goconvey command not found! Installing..." && $(MAKE) install-goconvey; };
	$(CONVEYCMD) ./... -v -race

install-goconvey:
	$(GO) get -v github.com/smartystreets/goconvey@v1.6.4
	$(GO) install -v github.com/smartystreets/goconvey@v1.6.4


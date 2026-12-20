SHELL := /bin/bash

BIN      	= $(CURDIR)/bin
BUILD_DIR   = $(CURDIR)/build

GOPATH		= $(HOME)/go
GOBIN		= $(GOPATH)/bin
GO			?= GOGC=off $(shell which go)

PATH := $(BIN):$(GOBIN):$(PATH)

# Printing
V = 0
Q = $(if $(filter 1,$V),,@)
M = $(shell printf "\033[34;1m▶\033[0m")

# Tools
$(BUILD_DIR):
	@mkdir -p $@

$(BIN):
	@mkdir -p $@
$(BIN)/%: | $(BIN) ; $(info $(M) building $(@F)…)
	$Q GOBIN=$(BIN) $(GO) install $(shell $(GO) list tool | grep $(@F))

# golangci-lint is recommended to be installed via the install script instead of go get
$(BIN)/golangci-lint: | $(BIN) ; $(info $(M) installing  golangci-lint…) @
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/HEAD/install.sh | sh -s v2.16.0

GOLANGCI_LINT = $(BIN)/golangci-lint
STRINGER = $(BIN)/stringer

TOOLS = $(STRINGER)

# Targets
.PHONY: lint
lint: | $(GOLANGCI_LINT) ; $(info $(M) running golint…) @ ## Run the project linters
	$Q $(GOLANGCI_LINT) run --max-issues-per-linter 10

.PHONY: test
test: ## Run all tests
	$Q $(GO) test ./... -skip '^TestLibpq$$' -timeout 20s -race
	$Q $(GO) test ./pkg/krb5/ -run '^TestLibpq$$' -count=1 -timeout 2m -race

.PHONY: test-e2e
test-e2e: ## Run the end-to-end tests running clients inside containers (requires Docker)
	$Q $(GO) test -tags e2e -run Container ./pkg/krb5/ -count=1 -timeout 10m -race

.PHONY: generate
generate: | $(TOOLS) ; $(info $(M) running go generate…) @ ## Run go generate
	$Q $(GO) generate ./...

.PHONY: fmt
fmt: ; $(info $(M) running gofmt…) @ ## Run gofmt on all source files
	$Q $(GO) fmt $(PKGS)

.PHONY: clean
clean: ; $(info $(M) cleaning…)	@ ## Cleanup everything
	@rm -rf $(BIN)
	@rm -rf $(BUILD)

.PHONY: build
build: test lint

.PHONY: help
help:
	@grep -E '^[ a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'

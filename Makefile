# Go parameters
GO ?= go
GOCMD=GO111MODULE=on $(GO)
GOBUILD=$(GOCMD) build
GOBUILDRACE=$(GOCMD) build -race
GOINSTALL=$(GOCMD) install
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod
GOFMT=$(GOCMD) fmt
CMD_PACKAGE = github.com/redis-performance/openstreaming-benchmark/cmd
DISTDIR = ./dist
OS_ARCHs = "linux/amd64 linux/arm64 linux/arm windows/amd64 darwin/amd64 darwin/arm64"

# Build-time GIT variables
ifeq ($(GIT_SHA),)
GIT_SHA:=$(shell git rev-parse HEAD)
endif

ifeq ($(GIT_DIRTY),)
GIT_DIRTY:=$(shell git diff --no-ext-diff 2> /dev/null | wc -l)
endif

.PHONY: all test coverage
all: test build

build:
	$(GOBUILD) \
	-ldflags="-X '$(CMD_PACKAGE).GitSHA1=$(GIT_SHA)' -X '$(CMD_PACKAGE).GitDirty=$(GIT_DIRTY)'" .

build-race:
	$(GOBUILDRACE) \
	-ldflags="-X '$(CMD_PACKAGE).GitSHA1=$(GIT_SHA)' -X '$(CMD_PACKAGE).GitDirty=$(GIT_DIRTY)'" .

checkfmt:
	@echo 'Checking gofmt';\
 	bash -c "diff -u <(echo -n) <(gofmt -d .)";\
	EXIT_CODE=$$?;\
	if [ "$$EXIT_CODE"  -ne 0 ]; then \
		echo '$@: Go files must be formatted with gofmt'; \
	fi && \
	exit $$EXIT_CODE

lint:
	$(GOINSTALL) github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.5.0
	golangci-lint run

get:
	$(GOMOD) download

test: get
	$(GOFMT) ./...
	$(GOTEST) -race -covermode=atomic ./...

coverage: get test
	$(GOTEST) -race -coverprofile=coverage.txt -covermode=atomic ./...


release:
	$(GOINSTALL) github.com/mitchellh/gox@v1.0.1
	GO111MODULE=on gox  -osarch ${OS_ARCHs} \
	    -ldflags="-X '$(CMD_PACKAGE).GitSHA1=$(GIT_SHA)' -X '$(CMD_PACKAGE).GitDirty=$(GIT_DIRTY)'" \
	    -output "${DISTDIR}/openstreaming-benchmark_{{.OS}}_{{.Arch}}" .

fmt:
	$(GOFMT) ./...


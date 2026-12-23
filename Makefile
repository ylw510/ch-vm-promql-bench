export PATH := $(PATH):/usr/local/go/bin

.PHONY: build test dashboards
build:
	go build -o build/bench ./cmd/bench

test:
	go test ./...

dashboards: build
	./build/bench dashboard build

GO ?= /opt/homebrew/opt/go/bin/go
GOROOT := $(shell $(GO) env GOROOT)

.PHONY: build run clean test e2e evaluate

build:
	mkdir -p bin web/dist
	cp "$(GOROOT)/lib/wasm/wasm_exec.js" web/dist/wasm_exec.js
	GOOS=js GOARCH=wasm $(GO) build -o web/dist/worker.wasm ./worker
	$(GO) build -o bin/master ./cmd/master

run: build
	./bin/master

test:
	$(GO) test ./...

e2e:
	npm run test:e2e

evaluate:
	bash scripts/run-evaluation.sh

clean:
	rm -rf bin web/dist

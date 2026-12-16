BINARY := bin/forsen-vods
PKG    := ./cmd/forsen-vods

.PHONY: build test test-js vet clean

build:
	@mkdir -p $(dir $(BINARY))
	go build -trimpath -o $(BINARY) $(PKG)

test: test-js
	go test -race ./...

test-js:
	node --test web/static/js/*.test.mjs

vet:
	go vet ./...

clean:
	rm -rf bin

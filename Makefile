BINARY := bin/forsen-vods
PKG    := ./cmd/forsen-vods

.PHONY: build build-static test test-js test-links-golden vet clean

build:
	@mkdir -p $(dir $(BINARY))
	go build -trimpath -o $(BINARY) $(PKG)

build-static:
	@mkdir -p $(dir $(BINARY))
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o $(BINARY)-linux-amd64 $(PKG)

test: test-js
	go test -race ./...

test-js:
	node --test web/static/js/*.test.mjs

test-links-golden:
	go test -v -count=1 -timeout 20m -run TestGoldenLinks ./internal/links

vet:
	go vet ./...

clean:
	rm -rf bin

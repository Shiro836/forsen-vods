BINARY := bin/forsen-vods
PKG    := ./cmd/forsen-vods

.PHONY: build test vet clean

build:
	@mkdir -p $(dir $(BINARY))
	go build -trimpath -o $(BINARY) $(PKG)

test:
	go test -race ./...

vet:
	go vet ./...

clean:
	rm -rf bin

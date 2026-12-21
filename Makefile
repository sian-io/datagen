.PHONY: build test bench lint

build:
	CGO_ENABLED=0 go build -o ./bin/datagen ./cmd/datagen

test:
	go test -race ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	go vet ./...

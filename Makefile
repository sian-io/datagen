.PHONY: build test test-integration bench lint ci

build:
	CGO_ENABLED=0 go build -o ./bin/datagen ./cmd/datagen

test:
	go test -race ./...

test-integration:
	go test -tags=integration -race ./internal/sink/s3 ./internal/sink/kafka

bench:
	go test -bench=. -benchmem ./...

lint:
	go vet ./...

ci: lint test build

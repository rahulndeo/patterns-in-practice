.PHONY: test lint build
test:
	go test -race ./...
lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
build:
	go build -o bin/patterns-in-practice .

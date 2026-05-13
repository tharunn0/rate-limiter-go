.PHONY: test format lint race tidy verify

test:
	go test -v ./...

race:
	go test -race ./...

format:
	go fmt ./...

lint:
	go vet ./...
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found."; \
		exit 1; \
	}
	golangci-lint run

tidy:
	go mod tidy

verify:
	go mod verify
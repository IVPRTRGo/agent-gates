.PHONY: build test lint demo serve

build:
	go build -o bin/agent-gates ./cmd/agent-gates

test:
	go test -race -count=1 ./...

lint:
	go vet ./...
	gofmt -l . | (! grep .)

demo:
	go run ./cmd/agent-gates run -provider mock -yes

serve:
	go run ./cmd/agent-gates serve -provider mock -addr :8080 -data ./data

VERSION ?= 0.1.0
BINARY  := k8s-upgrade
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: build build-linux test vet fmt demo clean

build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/k8s-upgrade

build-linux:
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(BINARY)-linux-amd64 ./cmd/k8s-upgrade

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w ./cmd ./internal ./tools

demo:
	go run ./tools/demo

clean:
	rm -rf bin
GO ?= go
IMAGE_PREFIX ?= docker.io/rickdevops/kto
TAG ?= dev

.PHONY: build test cover vet fmt-check images clean

build:
	./scripts/build.sh

test:
	CGO_ENABLED=1 $(GO) test -race -count=1 -cover ./...

cover:
	$(GO) test -count=1 -coverprofile=coverage.out ./...
	@$(GO) tool cover -func=coverage.out | tail -n 1
	@$(GO) tool cover -func=coverage.out | tail -n 1 | grep -q '100.0%' || (echo 'coverage must be 100.0%'; exit 1)

vet:
	$(GO) vet ./...

fmt-check:
	@test -z "$$(gofmt -l $$(find . -name '*.go' -not -path './.git/*'))" || (gofmt -l $$(find . -name '*.go' -not -path './.git/*'); exit 1)

images: build
	docker build -t $(IMAGE_PREFIX):$(TAG) -f Dockerfile .
	docker build -t $(IMAGE_PREFIX)-session-runtime:$(TAG) -f deploy/session-runtime.Dockerfile .

clean:
	rm -rf bin coverage.out

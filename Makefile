GOLANGCI_LINT_VERSION := v2.11.4
golangci_lint := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
IMAGE ?= gnosupervisor:dev

.PHONY: install
install:
	CGO_ENABLED=0 go install ./cmd/gnosupervisor

.PHONY: build
build:
	CGO_ENABLED=0 go build -o build/gnosupervisor ./cmd/gnosupervisor

.PHONY: lint
lint:
	$(golangci_lint) run ./...
	$(golangci_lint) run --build-tags realchain ./...

.PHONY: fmt
fmt:
	$(golangci_lint) fmt ./...

.PHONY: test
test:
	go test -v ./...

.PHONY: docker
docker:
	docker build -f deploy/Dockerfile -t $(IMAGE) .

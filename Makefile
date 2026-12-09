export XINBOX_POSTGRES_DSN ?= postgres://postgres:postgres@localhost:55432/postgres?sslmode=disable
export XINBOX_MYSQL_DSN ?= root:root@tcp(localhost:53306)/inbox
export XINBOX_REDIS_ADDR ?= localhost:56379
export XINBOX_NATS_URL ?= nats://localhost:54222
export XINBOX_RABBITMQ_URL ?= amqp://guest:guest@localhost:55672/
export XINBOX_KAFKA_BROKERS ?= localhost:59092
export XINBOX_SQS_ENDPOINT ?= http://localhost:59324

.PHONY: test test-integration up down lint vuln

test:
	go test -race -count=1 ./...

up:
	docker compose up -d --wait

down:
	docker compose down -v

test-integration: up
	go test -race -count=1 ./...

lint:
	test -z "$$(gofmt -l .)"
	go vet ./...
	golangci-lint run ./...

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@latest ./...

.PHONY: test test-integration lint build up down schema demo demo-real demo-outbox demo-outbox-real

# Matches the credentials in docker-compose.yml. Local throwaway values.
PG_DSN ?= postgres://orders:orders@localhost:5432/orders?sslmode=disable
KAFKA_BROKERS ?= localhost:9092

# `go -C go ...` runs as if cd'd into go/, where this pattern's module lives,
# without disturbing the working directory docker compose and db/ expect.

# The default suite needs nothing running: the tests that touch Postgres or the
# broker skip themselves when their environment variables are unset.
test:
	go -C go test -race ./...

# The same suite with the compose services wired in, so those tests run instead
# of skipping. Needs `make up` first.
test-integration:
	PATTERNS_PG_DSN='$(PG_DSN)' PATTERNS_KAFKA_BROKERS='$(KAFKA_BROKERS)' go -C go test -race -count=1 ./...

lint:
	go -C go vet ./...
	@test -z "$$(gofmt -l go)" || (gofmt -l go && exit 1)

build:
	go -C go build -o ../bin/naive-dual-write ./cmd/naive-dual-write
	go -C go build -o ../bin/outbox-relay ./cmd/outbox-relay

up:
	docker compose up -d --wait

# Deletes the data volume too, so db/schema re-runs on the next `make up`.
down:
	docker compose down -v

# Applies every db/schema file to the running Postgres. Each one is written to
# be re-runnable, so this adds tables a volume predates (0002, on a volume from
# increment 1) without deleting any data. Needs `make up` first.
schema:
	@for f in db/schema/*.sql; do \
		echo "==> $$f"; \
		docker compose exec -T postgres psql -q -v ON_ERROR_STOP=1 -U orders -d orders < $$f || exit 1; \
	done

# Runs the dual write in memory, with nothing else running.
demo:
	go -C go run ./cmd/naive-dual-write

# Runs it against the compose services. Needs `make up` first.
demo-real:
	go -C go run ./cmd/naive-dual-write -dsn='$(PG_DSN)' -brokers='$(KAFKA_BROKERS)'

# Places orders through the outbox and drains it with the relay, in memory,
# while a simulated broker outage refuses the first few publishes.
demo-outbox:
	go -C go run ./cmd/outbox-relay

# The same against the compose services. Needs `make up schema` first.
demo-outbox-real:
	go -C go run ./cmd/outbox-relay -dsn='$(PG_DSN)' -brokers='$(KAFKA_BROKERS)'

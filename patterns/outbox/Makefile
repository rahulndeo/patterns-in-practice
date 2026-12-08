.PHONY: test test-integration lint vuln build up down schema demo demo-real demo-outbox demo-outbox-real experiment experiment-all experiment-timeouts

# Matches the credentials in docker-compose.yml. Local throwaway values.
PG_DSN ?= postgres://orders:orders@localhost:5432/orders?sslmode=disable
KAFKA_BROKERS ?= localhost:9092

# One experiment run. Override any of them: make experiment MODE=send-then-save
MODE ?= outbox
ORDERS ?= 10000
FAIL_RATE ?= 0.01
BATCH ?= 100
SEED ?= 1
# Only the outbox modes use these: relays side by side, and (outbox-hang) how
# long each injected broker hang lasts.
RELAYS ?= 1
HANG ?= 5s
# Deadline on each PlaceOrder call, e.g. 5s. Empty (the default) sets none, and
# -place-timeout is then not passed at all.
PLACE_TIMEOUT ?=
# Relay deadline on each pass, and the claim transaction's
# idle_in_transaction_session_timeout (ADR 0003), e.g. 5s and 60s. Empty (the
# default) sets neither, which is how increment 3 ran.
PASS_TIMEOUT ?=
RELAY_IDLE_TIMEOUT ?=
# Where each run appends its row. results/results.csv holds the increment 3
# rows and is frozen: its header predates the timeout columns, so the
# experiment refuses to append to it. Scratch runs go here, untracked.
RESULTS ?= results/scratch.csv
# experiment-all repeats every configuration once per seed.
SEEDS ?= 1 2 3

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

# Known vulnerabilities in the module and its dependencies that the code
# actually calls.
vuln:
	go -C go run golang.org/x/vuln/cmd/govulncheck@latest ./...

build:
	go -C go build -o ../bin/naive-dual-write ./cmd/naive-dual-write
	go -C go build -o ../bin/outbox-relay ./cmd/outbox-relay
	go -C go build -o ../bin/experiment ./cmd/experiment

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

# One failure-injection run against the compose services, appending a row to
# $(RESULTS). Needs `make up schema` first. See EXPERIMENTS.md.
experiment:
	go -C go run ./cmd/experiment -dsn='$(PG_DSN)' -brokers='$(KAFKA_BROKERS)' \
		-mode=$(MODE) -orders=$(ORDERS) -fail-rate=$(FAIL_RATE) -batch=$(BATCH) -seed=$(SEED) \
		-relays=$(RELAYS) -hang=$(HANG) $(if $(PLACE_TIMEOUT),-place-timeout=$(PLACE_TIMEOUT)) \
		$(if $(PASS_TIMEOUT),-pass-timeout=$(PASS_TIMEOUT)) $(if $(RELAY_IDLE_TIMEOUT),-relay-idle-timeout=$(RELAY_IDLE_TIMEOUT)) \
		-results='$(CURDIR)/$(RESULTS)' -schema-dir='$(CURDIR)/db/schema'

# Every configuration once per seed in SEEDS:
#   - save-then-send, send-then-save and outbox at three fail rates (outbox at
#     batch 100);
#   - outbox at three batch sizes, at the default FAIL_RATE;
#   - the broker hang on 1000 orders at fail rate 0.01: naive-hang and
#     outbox-hang (batch 100, one relay) at 1s and 10s, and outbox-hang at 10s
#     with two relays; and naive-hang and outbox-hang at 10s with a 5s
#     PLACE_TIMEOUT, a caller with a request deadline.
# Slow: see EXPERIMENTS.md before running it.
experiment-all:
	@for seed in $(SEEDS); do \
		for mode in save-then-send send-then-save outbox; do \
			for rate in 0.001 0.01 0.05; do \
				$(MAKE) --no-print-directory experiment MODE=$$mode FAIL_RATE=$$rate SEED=$$seed || exit 1; \
			done; \
		done; \
		for batch in 10 100 500; do \
			$(MAKE) --no-print-directory experiment MODE=outbox BATCH=$$batch SEED=$$seed || exit 1; \
		done; \
		for hang in 1s 10s; do \
			$(MAKE) --no-print-directory experiment MODE=naive-hang ORDERS=1000 FAIL_RATE=0.01 HANG=$$hang SEED=$$seed || exit 1; \
			$(MAKE) --no-print-directory experiment MODE=outbox-hang ORDERS=1000 FAIL_RATE=0.01 BATCH=100 HANG=$$hang RELAYS=1 SEED=$$seed || exit 1; \
		done; \
		$(MAKE) --no-print-directory experiment MODE=outbox-hang ORDERS=1000 FAIL_RATE=0.01 BATCH=100 HANG=10s RELAYS=2 SEED=$$seed || exit 1; \
		$(MAKE) --no-print-directory experiment MODE=naive-hang ORDERS=1000 FAIL_RATE=0.01 BATCH=100 HANG=10s PLACE_TIMEOUT=5s SEED=$$seed || exit 1; \
		$(MAKE) --no-print-directory experiment MODE=outbox-hang ORDERS=1000 FAIL_RATE=0.01 BATCH=100 HANG=10s PLACE_TIMEOUT=5s SEED=$$seed || exit 1; \
	done

# Increment 4: the increment 3 runs that ADR 0003 should change, repeated with
# its two bounds set (PASS_TIMEOUT=5s, RELAY_IDLE_TIMEOUT=60s), once per seed,
# into results/increment-4.csv (tracked):
#   - outbox-hang at HANG 10s with one and two relays: the claims should now
#     stop at about 5s;
#   - outbox-hang at HANG 1s, one relay: a hang shorter than the deadline, so
#     nothing should change;
#   - outbox at FAIL_RATE 0.01, BATCH 100: the crash case, so the healthy path
#     shows no regression.
# Compare against the matching rows of results/results.csv.
experiment-timeouts:
	@for seed in $(SEEDS); do \
		for relays in 1 2; do \
			$(MAKE) --no-print-directory experiment MODE=outbox-hang ORDERS=1000 FAIL_RATE=0.01 BATCH=100 HANG=10s RELAYS=$$relays \
				PASS_TIMEOUT=5s RELAY_IDLE_TIMEOUT=60s RESULTS=results/increment-4.csv SEED=$$seed || exit 1; \
		done; \
		$(MAKE) --no-print-directory experiment MODE=outbox-hang ORDERS=1000 FAIL_RATE=0.01 BATCH=100 HANG=1s RELAYS=1 \
			PASS_TIMEOUT=5s RELAY_IDLE_TIMEOUT=60s RESULTS=results/increment-4.csv SEED=$$seed || exit 1; \
		$(MAKE) --no-print-directory experiment MODE=outbox FAIL_RATE=0.01 BATCH=100 \
			PASS_TIMEOUT=5s RELAY_IDLE_TIMEOUT=60s RESULTS=results/increment-4.csv SEED=$$seed || exit 1; \
	done

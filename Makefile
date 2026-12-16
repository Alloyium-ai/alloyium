.PHONY: help init deps demo demo-up demo-bus-up demo-bus-down fleet-up fleet-status fleet-down test
.DEFAULT_GOAL := help
DEMO = docker compose -f compose.demo.yaml
export REDIS_URL := redis://127.0.0.1:16379
export NATS_URL := nats://127.0.0.1:14222
help:
	@echo 'make demo runs the local PM, team and fusion example. make fleet-up keeps it running.'
	@echo 'make fleet-status lists peers. make fleet-down stops only the demo services.'
init:
	@mkdir -p .alloyium/demo
deps:
	bun install --frozen-lockfile
demo-bus-up:
	$(DEMO) up -d
demo demo-up: init deps demo-bus-up
	bun scripts/demo-fleet.ts --once
fleet-up: init deps demo-bus-up
	bun scripts/demo-fleet.ts --serve
fleet-status:
	bun scripts/demo-fleet.ts --status
fleet-down demo-bus-down:
	$(DEMO) down
test:
	bun test

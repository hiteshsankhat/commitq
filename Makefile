.DEFAULT_GOAL := help

.PHONY: help up down test lint fmt

help:
	@echo "make up    - start PostgreSQL and wait until it is ready"
	@echo "make down  - stop PostgreSQL and delete its data"
	@echo "make test  - run all tests with the race detector"
	@echo "make lint  - check the code for problems"
	@echo "make fmt   - format the code"

up:
	docker compose up -d --wait

down:
	docker compose down -v

test:
	go test -race -count=1 ./...

lint:
	golangci-lint run

fmt:
	golangci-lint fmt
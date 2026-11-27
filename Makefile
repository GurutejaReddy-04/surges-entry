# SurgesEntry — Distributed Event Processing Platform
IMAGE_TAG ?= v1.0.0

.PHONY: build-all build-ingestion build-processing build-notification test-all up down ps

build-all: build-ingestion build-processing build-notification

build-ingestion:
	docker build -t surges-entry/ingestion:$(IMAGE_TAG) -f services/ingestion/Dockerfile .

build-processing:
	docker build -t surges-entry/processing:$(IMAGE_TAG) -f services/processing/Dockerfile .

build-notification:
	docker build -t surges-entry/notification:$(IMAGE_TAG) -f services/notification/Dockerfile .

test-all:
	go test -v -count=1 ./pkg/platform/...
	go test -v -count=1 ./proto/...
	go test -v -count=1 ./services/notification/...
	go test -v -count=1 ./services/processing/...
	go test -v -count=1 ./services/ingestion/...
	go test -v -count=1 ./simulator/...

up:
	docker compose -f docker-compose.yml -f docker-compose.local.yml up -d

down:
	docker compose -f docker-compose.yml -f docker-compose.local.yml down

ps:
	docker compose -f docker-compose.yml -f docker-compose.local.yml ps

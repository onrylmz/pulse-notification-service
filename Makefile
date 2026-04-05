.PHONY: build test lint run swagger docker-up docker-down

build:
	go build -o bin/pulse ./cmd/pulse

test:
	go test -race -count=3 ./...

lint:
	go vet ./...
	@if [ -n "$$(gofmt -l .)" ]; then echo "Files not formatted:"; gofmt -l .; exit 1; fi

run: build
	./bin/pulse

swagger:
	swag fmt -g cmd/pulse/main.go
	swag init -g cmd/pulse/main.go -o docs

docker-up:
	docker-compose up --build -d

docker-down:
	docker-compose down -v

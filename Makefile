.PHONY: gen build test run clean

# Regenerate Go code from the .proto (needs protoc + the two Go plugins).
gen:
	protoc --go_out=. --go_opt=module=github.com/hthang0308/grpc-taskq \
	       --go-grpc_out=. --go-grpc_opt=module=github.com/hthang0308/grpc-taskq \
	       proto/taskq.proto

build:
	go build -o bin/server ./cmd/server
	go build -o bin/client ./cmd/client

test:
	go test ./...

run:
	go run ./cmd/server

clean:
	rm -rf bin

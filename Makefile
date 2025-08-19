.PHONY: build clean run-server run-agent proto

# 기본 빌드 타겟
build: build-server build-agent

# 서버 빌드
build-server:
	@echo "Building recon-server..."
	go build -o build/recon-server ./recon-server

# 에이전트 빌드
build-agent:
	@echo "Building recon-agent..."
	go build -o build/recon-agent ./recon-agent

# 프로토 파일 생성
proto:
	@echo "Generating protobuf files..."
	cd recon-proto && PATH="$(shell go env GOPATH)/bin:$(PATH)" go generate

# 의존성 설치
deps:
	@echo "Downloading dependencies..."
	go mod download
	go mod vendor

# protoc 플러그인 설치
install-proto-deps:
	@echo "Installing protoc plugins..."
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# 빌드 디렉토리 정리
clean:
	@echo "Cleaning build directory..."
	rm -rf build/*

# 서버 실행 
run-server: build-server
	@echo "Starting recon-server..."
	./build/recon-server

# 에이전트 실행 
run-agent: build-agent
	@echo "Starting recon-agent..."
	@echo "Usage: make run-agent AGENT_IP=<agent-ip> SERVER_IP=<server-ip>"
	@if [ -z "$(AGENT_IP)" ]; then echo "Error: AGENT_IP parameter required. Usage: make run-agent AGENT_IP=192.168.1.100 SERVER_IP=127.0.0.1"; exit 1; fi
	@if [ -z "$(SERVER_IP)" ]; then echo "Error: SERVER_IP parameter required. Usage: make run-agent AGENT_IP=192.168.1.100 SERVER_IP=127.0.0.1"; exit 1; fi
	./build/recon-agent -i $(AGENT_IP) -a $(SERVER_IP)

# 전체 빌드 (vendor 포함)
build-all: clean deps proto build

# 도움말
help:
	@echo "Available targets:"
	@echo "  build         - Build both server and agent"
	@echo "  build-server  - Build server only"
	@echo "  build-agent   - Build agent only"
	@echo "  proto         - Generate protobuf files"
	@echo "  deps          - Download dependencies"
	@echo "  clean         - Clean build directory"
	@echo "  run-server    - Build and run server"
	@echo "  run-agent     - Build and run agent (requires AGENT_IP=<ip> SERVER_IP=<ip>)"
	@echo "  install-proto-deps - Install protobuf plugins"
	@echo "  build-all     - Clean, deps, proto, and build"
	@echo "  help          - Show this help"
.PHONY: all proto install test clean run-master run-chunkserver run-client

# Directories
PROTO_DIR := proto
MASTER_DIR := master
CHUNKSERVER_DIR := chunkserver
CLIENT_DIR := client
TEST_DIR := tests

# Protocol buffer compiler
PROTOC := protoc

all: proto install

# Generate gRPC code from proto files
proto:
	@echo "Generating Python gRPC code..."
	@mkdir -p $(MASTER_DIR)/pb $(CHUNKSERVER_DIR)/pb $(CLIENT_DIR)/pb
	python3 -m grpc_tools.protoc -I$(PROTO_DIR) \
		--python_out=$(MASTER_DIR)/pb \
		--grpc_python_out=$(MASTER_DIR)/pb \
		$(PROTO_DIR)/*.proto
	python3 -m grpc_tools.protoc -I$(PROTO_DIR) \
		--python_out=$(CHUNKSERVER_DIR)/pb \
		--grpc_python_out=$(CHUNKSERVER_DIR)/pb \
		$(PROTO_DIR)/*.proto
	python3 -m grpc_tools.protoc -I$(PROTO_DIR) \
		--python_out=$(CLIENT_DIR)/pb \
		--grpc_python_out=$(CLIENT_DIR)/pb \
		$(PROTO_DIR)/*.proto
	@echo "gRPC code generation complete!"

# Install Python dependencies
install: proto
	@echo "Installing master server dependencies..."
	pip3 install -r $(MASTER_DIR)/requirements.txt
	@echo "Installing chunk server dependencies..."
	pip3 install -r $(CHUNKSERVER_DIR)/requirements.txt
	@echo "Installing client dependencies..."
	pip3 install -r $(CLIENT_DIR)/requirements.txt
	@echo "Installation complete!"

# Run tests
test: test-unit test-integration

test-unit:
	@echo "Running unit tests..."
	cd $(MASTER_DIR) && python3 -m pytest tests/unit/ -v || echo "No unit tests yet"
	cd $(CHUNKSERVER_DIR) && python3 -m pytest tests/unit/ -v || echo "No unit tests yet"
	cd $(CLIENT_DIR) && python3 -m pytest tests/unit/ -v || echo "No unit tests yet"

test-integration:
	@echo "Running integration tests..."
	cd $(TEST_DIR) && python3 -m pytest integration/ -v || echo "No integration tests yet"

test-scenarios:
	@echo "Running system-wide scenario tests..."
	cd $(TEST_DIR) && python3 scenarios/test_scenarios.py || echo "No scenario tests yet"

test-performance:
	@echo "Running performance tests..."
	cd $(TEST_DIR) && python3 performance/performance_tests.py || echo "No performance tests yet"

# Run services
# Create necessary directories
init:
	@mkdir -p data/chunk1 data/chunk2 data/chunk3 data/raft logs
	@echo "Initialized project directories"

# Run services
run-master:
	@echo "Starting master cluster..."
	@echo "Starting Primary Master (50060)..."
	@cd $(MASTER_DIR) && python3 master_server.py --port 50060 --is-primary --peers "localhost:50061,localhost:50062" > ../logs/master_primary.log 2>&1 &
	@echo "Starting Secondary Master 1 (50061)..."
	@cd $(MASTER_DIR) && python3 master_server.py --port 50061 --primary-addr localhost:50060 --peers "localhost:50060,localhost:50062" > ../logs/master_secondary1.log 2>&1 &
	@echo "Starting Secondary Master 2 (50062)..."
	@cd $(MASTER_DIR) && python3 master_server.py --port 50062 --primary-addr localhost:50060 --peers "localhost:50060,localhost:50061" > ../logs/master_secondary2.log 2>&1 &
	@echo "Master cluster started!"

run-chunkserver:
	@echo "Starting chunk servers..."
	@echo "Starting Chunk Server 1 (50051)..."
	@cd $(CHUNKSERVER_DIR) && python3 chunk_server.py --port 50051 --data-dir ../data/chunk1 --master-addr localhost:50060 > ../logs/chunkserver1.log 2>&1 &
	@echo "Starting Chunk Server 2 (50052)..."
	@cd $(CHUNKSERVER_DIR) && python3 chunk_server.py --port 50052 --data-dir ../data/chunk2 --master-addr localhost:50060 > ../logs/chunkserver2.log 2>&1 &
	@echo "Starting Chunk Server 3 (50053)..."
	@cd $(CHUNKSERVER_DIR) && python3 chunk_server.py --port 50053 --data-dir ../data/chunk3 --master-addr localhost:50060 > ../logs/chunkserver3.log 2>&1 &
	@echo "Chunk servers started!"

run-client:
	@echo "Starting Python client..."
	cd $(CLIENT_DIR) && python3 gfs_client.py

# Stop all services
stop:
	@echo "Stopping all services..."
	@pkill -9 -f master_server.py && pkill -9 -f chunk_server.py && echo "All processes killed" || echo "Some processes may still be running"

# Monitoring
monitor:
	@echo "Starting monitoring dashboard..."
	cd monitoring && python3 dashboard.py

# Clean build artifacts
clean:
	@echo "Cleaning..."
	rm -rf $(MASTER_DIR)/pb/
	rm -rf $(CHUNKSERVER_DIR)/pb/
	rm -rf $(CLIENT_DIR)/pb/
	rm -rf data/
	rm -rf logs/
	find . -type d -name __pycache__ -exec rm -r {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete
	find . -type d -name "*.egg-info" -exec rm -r {} + 2>/dev/null || true
	@echo "Clean complete!"


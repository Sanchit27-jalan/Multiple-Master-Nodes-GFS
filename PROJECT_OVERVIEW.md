# Multi-Master GFS Project Overview

This document provides a comprehensive analysis of the Multi-Master Google File System (GFS) implementation.

## 1. Project Structure & File Overview

The project is organized into three main components: Master, Chunk Server, and Client.

### Root Directory
- **`Makefile`**: Automation script for building (generating gRPC code), installing dependencies, running servers, and testing.
- **`README.md`**: High-level documentation and usage instructions.
- **`proto/gfs.proto`**: Protocol Buffers definition file. It defines the gRPC services (`GFSService`, `ChunkServerService`) and messages used for communication between components.

### `master/` (Master Server)
The Master server manages file system metadata and coordinates chunk operations.
- **`master_server.py`**: The entry point. Initializes the `MasterServer` class, starts the gRPC server, and manages background tasks (heartbeats, lease cleanup).
- **`internal/`**:
    - **`service/gfs_service.py`**: Implements the `GFSService` gRPC interface. Handles requests like `CreateFile`, `ReadFile`, `WriteFile`, etc.
    - **`metadata/metadata.py`**: Manages chunk metadata (`ChunkMetadata`), including locations (which chunk servers hold replicas), leases, and stale replica detection.
    - **`namespace/trie.py`**: Implements a Trie data structure to store the file system directory tree (`FileMetadata`).
    - **`raft/raft.py`**: Implements the Raft consensus algorithm for leader election among master nodes (Primary/Secondary).
    - **`fault_tolerance.py`**: Manages recovery from failures (e.g., re-replication).
    - **`multi_master.py`**: Handles synchronization between the primary and secondary masters.
    - **`load_balancer.py`**: Distributes read requests across masters.
    - **`enhancements.py`**: Implements ACLs, Snapshots, and Quotas.

### `chunkserver/` (Chunk Server)
The Chunk Server stores the actual data chunks on the local disk.
- **`chunk_server.py`**: The entry point. Initializes the `ChunkServer` class, manages local storage, and sends heartbeats to the master.
- **`internal/service/chunk_service.py`**: Implements the `ChunkServerService` gRPC interface. Handles direct data operations like `ReadChunk`, `WriteChunk`, `AppendChunk`.

### `client/` (Client Library)
The Client library provides an API for applications to interact with GFS.
- **`gfs_client.py`**: Defines the `GFSClient` class.
    - **Status**: Fully implemented. It connects to the Master server via gRPC to perform file operations (`CreateFile`, `ReadFile`, `WriteFile`, etc.).

### `monitoring/`
- **`dashboard.py`**: Likely a web dashboard for viewing system metrics (not fully analyzed but standard for such projects).

---

## 2. Implementation Details

### Core Functionality
- **Communication**: Uses **gRPC** with **Protocol Buffers**. The `.proto` file defines the contract.
- **Concurrency**: Heavy use of `asyncio` and `threading` for handling concurrent requests and background tasks.

### Write Flow (`WriteFile`)
1.  **Client** asks Master for the chunk location and lease holder.
2.  **Master** checks if a lease exists. If not, it grants a lease to one of the replicas (Primary).
3.  **Master** returns the locations (Primary + Secondaries) to the Client.
4.  **Client** pushes data to all replicas (chain replication or parallel push).
5.  **Client** sends a write request to the **Primary Replica**.
6.  **Primary** assigns a serial number to the mutation, applies it locally, and forwards it to all **Secondary Replicas**.
7.  **Secondaries** apply the mutation and confirm to Primary.
8.  **Primary** replies to Client only if all replicas succeeded.

### Read Flow (`ReadFile`)
1.  **Client** calculates chunk index from file offset.
2.  **Client** asks Master for chunk locations.
3.  **Master** returns a list of chunk servers holding that chunk.
4.  **Client** reads data directly from one of the chunk servers (closest or random).

### Fault Tolerance
- **Heartbeats**: Chunk servers send periodic heartbeats to Master (every 5s).
- **Re-replication**: If Master detects a dead chunk server (missing heartbeats), it initiates re-replication of chunks to other servers to maintain the replication factor (default 3).
- **Stale Replica Detection**: Master maintains version numbers for chunks. If a chunk server misses a mutation (e.g., was down), its version will be stale. Master detects this during heartbeats or read requests and garbage collects stale replicas.

### Multi-Master
- **Raft Consensus**: Used to elect a leader (Primary Master) among the master nodes.
- **Metadata Sync**: The Primary Master synchronizes metadata updates (file creation, chunk allocation) to Secondary Masters to ensure consistency.

---

## 3. How to Run and Test

The project uses a `Makefile` to simplify operations.

### Prerequisites
- Python 3.8+
- `pip`
- `protoc` (Protocol Buffers compiler)

### Step 1: Installation & Setup
Generate gRPC code and install dependencies:
```bash
make install
```
*This runs `make proto` internally to generate the python files in `pb/` directories.*

Initialize data directories:
```bash
make init
```

### Step 2: Running the System
You can run the entire system using the updated Makefile commands.

**Terminal 1: Start Chunk Servers**
```bash
make run-chunkserver
```
*This command starts 3 Chunk Servers in the background on ports 50051, 50052, and 50053.*

**Terminal 2: Start Master Cluster**
```bash
make run-master
```
*This command starts the Primary Master (50060) and two Secondary Masters (50061, 50062) in the background.*

### Step 3: Stopping the System
To stop all running master and chunk server processes:
```bash
make stop
```

### Step 4: Testing
The project includes several test suites.

**Unit Tests**:
```bash
make test-unit
```

**Integration Tests**:
```bash
make test-integration
```

**System Scenarios**:
```bash
make test-scenarios
```

### Client Usage
The `gfs_client.py` is fully functional. You can use it to interact with the running system:

```python
from client.gfs_client import GFSClient

with GFSClient("localhost:50060") as client:
    client.create_file("/test.txt")
    client.write_file("/test.txt", b"Hello World")
    print(client.read_file("/test.txt"))
```

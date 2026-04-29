# Multi-Master Load Balancing Implementation

## Overview

This document describes the implementation of **Option 1: Client-Side Master Discovery** for enabling true multi-master load balancing in the GFS system.

## What Was Implemented

### 1. Protocol Buffer Changes (`proto/gfs.proto`)

Added new RPC and messages for master discovery:

```protobuf
// New RPC in GFSService
rpc GetMasterList(GetMasterListRequest) returns (GetMasterListResponse);

// New messages
message GetMasterListRequest {
  // Empty - no parameters needed
}

message GetMasterListResponse {
  bool success = 1;
  string error_message = 2;
  string primary_master = 3;  // Address of primary/leader master
  repeated string secondary_masters = 4;  // Addresses of secondary masters
  bool is_primary = 5;  // Whether this master is the primary
}
```

### 2. Service Implementation (`master/internal/service/gfs_service.py`)

Implemented `GetMasterList` RPC handler that:
- Returns the primary master address (from Raft leader or configuration)
- Returns all secondary master addresses (from peers list)
- Indicates whether the responding master is the primary

### 3. Enhanced Client (`client/gfs_client.py`)

Completely rewritten `GFSClient` class with:

**New Features**:
- **Master Discovery**: Automatically discovers all masters on connection
- **Connection Pooling**: Maintains connections to all masters
- **Load Balancing**: Distributes read operations across secondary masters
- **Automatic Failover**: Falls back to primary if secondary fails
- **Load Tracking**: Tracks request counts and loads per master

**Operation Routing**:
- **Write Operations** (Create, Write, Append, Delete): Always use primary master
- **Read Operations** (Read, List, GetMetadata, GetChunkLocations): Use load balancing across secondaries

**Load Balancing Strategy**:
- Round-robin selection among healthy secondary masters
- Health checking (masters with recent activity)
- Automatic fallback to primary if no healthy secondaries

### 4. Interactive Client Updates (`interactive_client.py`)

Added:
- `masters` command to show master information and statistics
- Enhanced `connect` command with `--no-lb` flag to disable load balancing
- Automatic display of discovered masters on connection

## How It Works

### Connection Flow

```
1. Client connects to initial master (e.g., localhost:50060)
2. Client calls GetMasterList RPC
3. Master returns: primary + list of secondaries
4. Client establishes connections to all masters
5. Client uses load balancing for reads, primary for writes
```

### Read Operation Flow (with Load Balancing)

```
Client → Select Secondary Master (round-robin)
         ↓
    Secondary handles read
         ↓
    Response to Client
```

If secondary fails:
```
Client → Retry with Primary Master
         ↓
    Primary handles read
         ↓
    Response to Client
```

### Write Operation Flow

```
Client → Primary Master (always)
         ↓
    Primary processes write
         ↓
    Primary syncs metadata to Secondaries (via Raft)
         ↓
    Response to Client
```

## Usage

### Basic Usage

```python
from client.gfs_client import GFSClient

# Create client with load balancing enabled (default)
client = GFSClient("localhost:50060", enable_load_balancing=True)

# Get master information
info = client.get_master_info()
print(f"Primary: {info['primary_master']}")
print(f"Secondaries: {info['secondary_masters']}")

# Read operations will use load balancing
data = client.read_file("/test/file.txt")

# Write operations always use primary
client.write_file("/test/file.txt", b"Hello")
```

### Disable Load Balancing

```python
# Disable load balancing (all operations go to primary)
client = GFSClient("localhost:50060", enable_load_balancing=False)
```

### Interactive Client

```bash
python interactive_client.py

(gfs) connect localhost:50060
Connected to master at localhost:50060
  Primary: localhost:50060
  Secondaries: localhost:50061, localhost:50062
  Load balancing: ENABLED (reads will use secondaries)

(gfs) masters
Master Nodes Information:
  Primary Master: localhost:50060
  Secondary Masters: localhost:50061, localhost:50062
  Load Balancing: ENABLED
  Total Masters: 3

Request Statistics:
  localhost:50061: 5 requests, load: 0.50 req/s
  localhost:50062: 3 requests, load: 0.30 req/s
```

## Benefits

1. **True Load Balancing**: Read requests are distributed across secondary masters
2. **Better Resource Utilization**: Secondary masters are now actively used
3. **High Availability**: Automatic failover if secondary fails
4. **Backward Compatible**: Works with single master (no secondaries)
5. **Transparent**: Client handles all complexity automatically

## Next Steps

After implementing this, you need to:

1. **Regenerate Protocol Buffers**:
   ```bash
   make proto
   ```

2. **Restart Masters**: Restart all master servers to pick up the new RPC

3. **Test**: Use the interactive client to verify load balancing is working

## Architecture Diagram

```
┌─────────────┐
│   Client    │
└──────┬──────┘
       │
       ├─── GetMasterList ───► Primary Master
       │
       ├─── Write Ops ────────► Primary Master (always)
       │
       └─── Read Ops ────────► Secondary Masters (load balanced)
                                │
                                ├──► Secondary 1
                                ├──► Secondary 2
                                └──► (fallback to Primary if needed)
```

## Notes

- **Consistency**: All writes go through primary, ensuring strong consistency
- **Performance**: Reads are distributed, improving throughput
- **Fault Tolerance**: Automatic failover ensures availability
- **Monitoring**: Client tracks statistics for each master


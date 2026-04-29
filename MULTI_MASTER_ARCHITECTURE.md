# Multi-Master Architecture Analysis

## Current Architecture

### How Multi-Master Works

1. **Master Nodes Setup**:
   - **Primary Master**: One master designated as primary (e.g., `localhost:50060`)
   - **Secondary Masters**: Two or more secondary masters (e.g., `localhost:50061`, `localhost:50062`)
   - All masters know about each other via the `peers` list

2. **Raft Consensus**:
   - Masters use **Raft algorithm** for leader election
   - The Raft leader becomes the "primary" master
   - If primary fails, Raft automatically elects a new leader from secondaries

3. **Metadata Synchronization**:
   - When primary master processes a write operation, it:
     - Appends the update to Raft log
     - Syncs metadata to all secondary masters via `SyncMetadata` RPC
   - All masters maintain consistent metadata

4. **Load Balancer (Internal)**:
   - `LoadBalancer` class exists in `master/internal/load_balancer.py`
   - It tracks load, latency, and health of masters
   - **BUT**: It's only used internally by masters, NOT exposed to clients

### The Problem: Client Only Connects to Primary

**Current Client Behavior**:
```python
# Client connects to ONE master address
client = GFSClient("localhost:50060")  # Always primary
```

**What Happens**:
1. Client connects to primary master (`localhost:50060`)
2. All requests (reads AND writes) go to primary master
3. Primary master handles everything:
   - Writes: Primary processes and syncs to secondaries
   - Reads: Primary handles all read requests
4. Secondary masters are **not used by clients** - they only:
   - Receive metadata syncs from primary
   - Participate in Raft elections
   - Stand by for failover

### Why This Design?

**Advantages**:
- ✅ **Consistency**: All writes go through primary, ensuring strong consistency
- ✅ **Simplicity**: Client doesn't need to know about multiple masters
- ✅ **Failover**: If primary fails, Raft elects new leader automatically

**Limitations**:
- ❌ **No Load Balancing**: All read traffic goes to primary master
- ❌ **Bottleneck**: Primary master handles all client requests
- ❌ **Underutilized Resources**: Secondary masters sit idle (only for failover)

## How to Fix: Enable Client-Side Load Balancing

### Option 1: Client-Side Master Discovery (Recommended)

Modify the client to:
1. Connect to primary master initially
2. Query for list of available masters
3. For read operations, select a secondary master using load balancing
4. For write operations, always use primary/leader

**Implementation Steps**:
1. Add `GetMasterList` RPC to `GFSService` in `gfs.proto`
2. Implement in `gfs_service.py` to return all master addresses
3. Modify `GFSClient` to:
   - Discover masters on connection
   - Use load balancer for read operations
   - Use primary for write operations

### Option 2: Proxy/Load Balancer in Front

Add a proxy server that:
- Clients connect to proxy
- Proxy distributes reads to secondary masters
- Proxy forwards writes to primary master

### Option 3: Master Redirects

When client connects to primary:
- Primary can redirect read requests to secondary masters
- Client follows redirects

## Current Code Flow

### Write Operation Flow:
```
Client → Primary Master (localhost:50060)
         ↓
    Primary processes write
         ↓
    Primary syncs metadata to Secondaries (via Raft + SyncMetadata)
         ↓
    Response to Client
```

### Read Operation Flow:
```
Client → Primary Master (localhost:50060)
         ↓
    Primary handles read
         ↓
    Response to Client
```

**Note**: Secondary masters are NOT in the read path!

## Summary

**Multi-master IS working**, but only for:
- ✅ Metadata consistency (via Raft + SyncMetadata)
- ✅ High availability (automatic failover)
- ❌ **NOT for load balancing reads** (all reads go to primary)

The `LoadBalancer` class exists but is **not being used** because:
- Clients don't know about secondary masters
- No RPC to discover masters
- Client always connects to one master

To enable true multi-master load balancing, you need to implement one of the options above.


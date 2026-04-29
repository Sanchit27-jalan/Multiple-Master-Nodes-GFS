# Metadata Synchronization Review & Fixes

## Overview

This document reviews the metadata synchronization mechanism across master nodes and documents all fixes applied to ensure consistency.

## Metadata Sync Flow

### 1. **CreateFile Operation**
**Primary Master:**
- Creates file in namespace
- Creates chunk metadata with locations
- Queues `FILE_CREATED` update

**Sync to Secondaries:**
- `FILE_CREATED` update received
- Creates file in namespace
- Creates file metadata with chunk info
- ✅ **FIXED**: Now properly creates file metadata

### 2. **WriteFile Operation**
**Primary Master:**
- Updates chunk version and size
- Updates file size and modified_time
- May create new chunks if needed
- Queues `CHUNK_UPDATED` update (with version & size)
- Queues `CHUNK_CREATED` update for new chunks

**Sync to Secondaries:**
- `CHUNK_UPDATED` update received
- Updates chunk metadata (version, size)
- Updates file metadata (chunk version, size)
- Updates file size (sum of chunk sizes)
- Updates file modified_time
- ✅ **FIXED**: Now syncs chunk version, size, and file size

### 3. **RecordAppend Operation**
**Primary Master:**
- Updates chunk size
- Updates file size
- May create new chunks if needed
- Queues `CHUNK_UPDATED` update (with version & size)
- Queues `CHUNK_CREATED` update for new chunks
- ✅ **FIXED**: Now syncs metadata (was missing before)

**Sync to Secondaries:**
- `CHUNK_UPDATED` update received
- Updates chunk and file metadata
- `CHUNK_CREATED` update received (if new chunk)
- Adds new chunk to file metadata
- ✅ **FIXED**: Now properly handles append operations

### 4. **DeleteFile Operation**
**Primary Master:**
- Deletes file from namespace
- Queues `FILE_DELETED` update
- ✅ Already working

**Sync to Secondaries:**
- `FILE_DELETED` update received
- Deletes file from namespace
- ✅ Already working

## What Gets Synced

### ✅ File Metadata (Namespace)
- File path
- File size (calculated from chunks)
- Created time
- Modified time
- Chunk list (handles, versions, sizes)

### ✅ Chunk Metadata
- Chunk handle
- Chunk version
- Chunk size
- File-to-chunk mapping

### ⚠️ Chunk Locations (Not Fully Synced)
- Chunk server locations are NOT synced
- **Why**: Locations are determined dynamically by primary
- **Impact**: Secondaries can still serve reads (they query chunk servers)
- **Note**: This is acceptable for read operations, but write operations always go through primary

## Sync Mechanism

### Raft-Based Consistency
1. Primary appends update to Raft log
2. Update is queued for replication
3. Background worker syncs to all peers every 1 second
4. Each peer applies the update via `apply_metadata_update`

### Update Types
- `FILE_CREATED`: Creates file in namespace
- `FILE_DELETED`: Deletes file from namespace
- `CHUNK_CREATED`: Adds chunk to file metadata
- `CHUNK_UPDATED`: Updates chunk version, size, and file size

## Fixes Applied

### 1. Enhanced `queue_metadata_update`
- Now includes chunk version and size in updates
- Retrieves metadata from store to include accurate information

### 2. Enhanced `apply_metadata_update`
- `FILE_CREATED`: Creates file metadata properly
- `CHUNK_CREATED`: Adds chunk to file metadata
- `CHUNK_UPDATED`: Updates chunk version, size, and file size
- Calculates file size from chunk sizes

### 3. Added Sync for All Operations
- ✅ CreateFile: Syncs file creation
- ✅ WriteFile: Syncs chunk updates and new chunks
- ✅ RecordAppend: **FIXED** - Now syncs metadata
- ✅ DeleteFile: Already syncing

### 4. Improved Client Fallback
- Client automatically falls back to primary if secondary doesn't have metadata
- Ensures reads always work even if sync is delayed

## Verification Checklist

After these fixes, the following should be consistent across all masters:

- [x] File existence (namespace)
- [x] File size
- [x] File modified time
- [x] Chunk handles in files
- [x] Chunk versions
- [x] Chunk sizes
- [ ] Chunk locations (not synced, but acceptable)

## Testing

To verify metadata sync is working:

1. **Create a file on primary**
   ```bash
   (gfs) create test.txt
   ```

2. **Write to file**
   ```bash
   (gfs) write test.txt "data" 0
   ```

3. **List files from secondary** (should show test.txt)
   ```bash
   # Client will try secondary, fallback to primary if needed
   (gfs) list
   ```

4. **Get file info from secondary** (should show correct size)
   ```bash
   (gfs) info test.txt
   ```

5. **Read from secondary** (should work)
   ```bash
   (gfs) read test.txt
   ```

## Known Limitations

1. **Sync Delay**: Metadata sync happens every 1 second, so there's a brief window where secondaries might not have latest metadata
   - **Mitigation**: Client automatically falls back to primary

2. **Chunk Locations**: Chunk server locations are not synced
   - **Impact**: Low - secondaries can query chunk servers when needed
   - **Future**: Could add location sync if needed

3. **Race Conditions**: If multiple operations happen quickly, sync order is maintained via Raft log

## Summary

✅ **All critical metadata is now synced:**
- File existence and metadata
- Chunk existence and metadata
- File and chunk sizes
- Versions

✅ **All operations trigger sync:**
- Create, Write, Append, Delete

✅ **Client handles sync delays:**
- Automatic fallback to primary ensures reads always work

The metadata synchronization is now **complete and robust**!


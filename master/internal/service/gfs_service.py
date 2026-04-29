"""
GFS Master Service Implementation - Complete gRPC Service Handlers
"""

import logging
import sys
import os
import time
from typing import List, Optional
import grpc

# Add master directory and pb directory to path for imports
master_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
pb_dir = os.path.join(master_dir, 'pb')

if master_dir not in sys.path:
    sys.path.insert(0, master_dir)
if pb_dir not in sys.path:
    sys.path.insert(0, pb_dir)

# These imports will work once protobuf is generated
try:
    # Import gfs_pb2 and make it available as top-level module
    from pb import gfs_pb2
    sys.modules['gfs_pb2'] = gfs_pb2
    
    # Now import gfs_pb2_grpc
    from pb import gfs_pb2_grpc
except ImportError as e:
    # Create stub classes if protobuf not generated yet
    class Stub:
        pass
    gfs_pb2 = Stub()
    gfs_pb2_grpc = Stub()

logger = logging.getLogger(__name__)

# Constants
CHUNK_SIZE = 64 * 1024 * 1024  # 64MB chunks
LEASE_DURATION = 60.0  # 60 seconds
DEFAULT_REPLICATION = 3


class GFSServiceImpl:
    """Complete GFS Service Implementation"""
    
    def __init__(self, master_server):
        self.master = master_server
    
    def CreateFile(self, request, context):
        """Create a new file"""
        try:
            file_path = request.file_path
            replication_factor = request.replication_factor or DEFAULT_REPLICATION
            
            # Check if file already exists
            if self.master.namespace.exists(file_path):
                return gfs_pb2.CreateFileResponse(
                    success=False,
                    error_message=f"File already exists: {file_path}"
                )
            
            # Select chunk servers
            try:
                servers = self.master.select_chunk_servers(replication_factor, None)
            except ValueError as e:
                return gfs_pb2.CreateFileResponse(
                    success=False,
                    error_message=str(e)
                )
            
            # Generate chunk handle
            chunk_handle = self.master.generate_chunk_handle()
            
            # Create chunk locations
            locations = []
            for server in servers:
                from master.internal.metadata.metadata import ChunkLocation
                locations.append(ChunkLocation(
                    server_id=server.server_id,
                    address=server.address,
                    port=server.port,
                    chunk_handle=chunk_handle,
                    version=1
                ))
            
            # Create chunk metadata
            chunk_meta = self.master.metadata.create_chunk(chunk_handle, locations)
            
            # Add chunk to file
            self.master.metadata.add_chunk_to_file(file_path, chunk_handle)
            
            # Create file metadata
            from master.internal.namespace.trie import FileMetadata, ChunkInfo as NamespaceChunkInfo
            file_meta = FileMetadata(
                path=file_path,
                is_directory=False,
                size=0,
                created_time=int(time.time()),
                modified_time=int(time.time()),
                chunks=[NamespaceChunkInfo(
                    handle=chunk_handle,
                    version=1,
                    size=0,
                    index=0
                )]
            )
            
            # Add to namespace
            self.master.namespace.create_path(file_path, False, file_meta)
            
            # Queue metadata update for synchronization to secondary masters
            if self.master.multi_master:
                try:
                    from pb import gfs_pb2 as pb_gfs
                    if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                        update_type = pb_gfs.MetadataUpdate.UpdateType.FILE_CREATED
                    else:
                        update_type = 0  # FILE_CREATED
                    self.master.multi_master.queue_metadata_update(
                        update_type, file_path, chunk_handle
                    )
                except Exception as e:
                    logger.warning(f"Failed to queue metadata update for file creation: {e}")
            
            # Convert to response
            chunk_handles = [gfs_pb2.ChunkHandle(
                handle=chunk_handle,
                version=1,
                size=0
            )]
            
            return gfs_pb2.CreateFileResponse(
                success=True,
                chunks=chunk_handles
            )
            
        except Exception as e:
            logger.error(f"CreateFile error: {e}", exc_info=True)
            return gfs_pb2.CreateFileResponse(
                success=False,
                error_message=str(e)
            )
    
    def ReadFile(self, request, context):
        """Read data from a file with metadata lookup and direct chunk access"""
        try:
            file_path = request.file_path
            offset = request.offset
            length = request.length if request.length > 0 else CHUNK_SIZE
            
            # Get file metadata
            file_meta = self.master.namespace.get_metadata(file_path)
            if not file_meta:
                return gfs_pb2.ReadFileResponse(
                    success=False,
                    error_message=f"File not found: {file_path}"
                )
            
            # Calculate which chunk(s) we need
            chunk_index = offset // CHUNK_SIZE
            chunk_offset = offset % CHUNK_SIZE
            
            if chunk_index >= len(file_meta.chunks):
                return gfs_pb2.ReadFileResponse(
                    success=False,
                    error_message=f"Offset {offset} beyond file size"
                )
            
            # Get chunk locations
            chunk_info = file_meta.chunks[chunk_index]
            chunk_meta = self.master.metadata.get_chunk_metadata(chunk_info.handle)
            if not chunk_meta:
                return gfs_pb2.ReadFileResponse(
                    success=False,
                    error_message=f"Chunk {chunk_info.handle} not found"
                )
            
            # Read from chunk servers (try primary first, then replicas)
            data = b""
            remaining = length
            current_offset = chunk_offset
            current_chunk_index = chunk_index
            
            while remaining > 0 and current_chunk_index < len(file_meta.chunks):
                chunk_info = file_meta.chunks[current_chunk_index]
                chunk_meta = self.master.metadata.get_chunk_metadata(chunk_info.handle)
                
                if not chunk_meta:
                    break
                
                # IMPROVED STALE REPLICA DETECTION: Check replica health before reading
                # Prefer replicas with highest version (most up-to-date)
                # Sort locations: non-stale first, then by version (highest first)
                sorted_locations = sorted(
                    chunk_meta.locations,
                    key=lambda loc: (
                        loc.server_id in chunk_meta.stale_replicas,  # Stale replicas last
                        -loc.version  # Higher version first (negative for descending)
                    )
                )
                
                read_success = False
                for loc in sorted_locations:
                    # Skip stale replicas (they should be last, but double-check)
                    if loc.server_id in chunk_meta.stale_replicas:
                        logger.debug(f"Skipping stale replica {loc.server_id} for chunk {chunk_info.handle}")
                        continue
                    
                    try:
                        # Direct chunk server access
                        chunk_data = self._read_from_chunk_server(
                            loc.address, loc.port, chunk_info.handle,
                            current_offset, min(remaining, CHUNK_SIZE - current_offset)
                        )
                        if chunk_data:
                            data += chunk_data
                            read_length = len(chunk_data)
                            remaining -= read_length
                            read_success = True
                            logger.debug(f"Read {read_length} bytes from replica {loc.server_id} (version {loc.version})")
                            break
                    except Exception as e:
                        logger.warning(f"Failed to read from {loc.address}:{loc.port}: {e}")
                        # Mark as potentially stale
                        self.master.metadata.mark_stale_replica(
                            chunk_info.handle, loc.server_id
                        )
                        continue
                
                if not read_success:
                    return gfs_pb2.ReadFileResponse(
                        success=False,
                        error_message="Failed to read from any chunk server"
                    )
                
                # Move to next chunk if needed
                if current_offset + read_length >= CHUNK_SIZE:
                    current_chunk_index += 1
                    current_offset = 0
                else:
                    current_offset += read_length
                    break
            
            # Convert locations to response format
            chunk_locations = []
            for loc in chunk_meta.locations:
                chunk_locations.append(gfs_pb2.ChunkLocation(
                    server_address=f"{loc.address}:{loc.port}",
                    port=loc.port,
                    chunk_handle=gfs_pb2.ChunkHandle(
                        handle=loc.chunk_handle,
                        version=loc.version,
                        size=chunk_meta.size
                    )
                ))
            
            return gfs_pb2.ReadFileResponse(
                success=True,
                data=data,
                chunk_locations=chunk_locations
            )
            
        except Exception as e:
            logger.error(f"ReadFile error: {e}", exc_info=True)
            return gfs_pb2.ReadFileResponse(
                success=False,
                error_message=str(e)
            )
    
    def WriteFile(self, request, context):
        """Write data to a file with lease mechanism and 3-way replication"""
        try:
            file_path = request.file_path
            data = request.data
            offset = request.offset
            
            # Get file metadata
            file_meta = self.master.namespace.get_metadata(file_path)
            if not file_meta:
                return gfs_pb2.WriteFileResponse(
                    success=False,
                    error_message=f"File not found: {file_path}"
                )
            
            # Calculate which chunk we need
            chunk_index = offset // CHUNK_SIZE
            chunk_offset = offset % CHUNK_SIZE
            
            # Ensure we have enough chunks
            while chunk_index >= len(file_meta.chunks):
                # Create new chunk
                chunk_handle = self.master.generate_chunk_handle()
                servers = self.master.select_chunk_servers(DEFAULT_REPLICATION, None)
                
                from master.internal.metadata.metadata import ChunkLocation
                locations = [ChunkLocation(
                    server_id=s.server_id,
                    address=s.address,
                    port=s.port,
                    chunk_handle=chunk_handle,
                    version=1
                ) for s in servers]
                
                chunk_meta = self.master.metadata.create_chunk(chunk_handle, locations)
                self.master.metadata.add_chunk_to_file(file_path, chunk_handle)
                
                from master.internal.namespace.trie import ChunkInfo as NamespaceChunkInfo
                file_meta.chunks.append(NamespaceChunkInfo(
                    handle=chunk_handle,
                    version=1,
                    size=0,
                    index=len(file_meta.chunks)
                ))
                
                # Queue metadata update for new chunk creation
                if self.master.multi_master:
                    try:
                        from pb import gfs_pb2 as pb_gfs
                        if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                            update_type = pb_gfs.MetadataUpdate.UpdateType.CHUNK_CREATED
                        else:
                            update_type = 2  # CHUNK_CREATED
                        self.master.multi_master.queue_metadata_update(
                            update_type, file_path, chunk_handle,
                            chunk_version=1,
                            chunk_size=0
                        )
                    except Exception as e:
                        logger.warning(f"Failed to queue metadata update for new chunk in write: {e}")
                
                        # Queue metadata update for new chunk creation
                        if self.master.multi_master:
                            try:
                                from pb import gfs_pb2 as pb_gfs
                                if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                                    update_type = pb_gfs.MetadataUpdate.UpdateType.CHUNK_CREATED
                                else:
                                    update_type = 2  # CHUNK_CREATED
                                self.master.multi_master.queue_metadata_update(
                                    update_type, file_path, chunk_handle,
                                    chunk_version=1,
                                    chunk_size=0
                                )
                            except Exception as e:
                                logger.warning(f"Failed to queue metadata update for new chunk: {e}")
            
            chunk_info = file_meta.chunks[chunk_index]
            chunk_meta = self.master.metadata.get_chunk_metadata(chunk_info.handle)
            
            if not chunk_meta:
                return gfs_pb2.WriteFileResponse(
                    success=False,
                    error_message=f"Chunk metadata not found for chunk {chunk_info.handle}"
                )
            
            # SYNC VERSIONS: Get actual versions from chunk servers before writing
            # This ensures master metadata matches reality
            self._sync_chunk_versions(chunk_info, chunk_meta)
            
            # Grant or get lease WITH PROPER LOCKING to prevent race condition
            with chunk_meta.lock:
                lease = chunk_meta.lease
                current_time = time.time()
                if not lease or current_time > lease.expiration:
                    # Select primary (prefer non-stale replica, otherwise first location)
                    if not chunk_meta.locations:
                        return gfs_pb2.WriteFileResponse(
                            success=False,
                            error_message="No chunk locations available"
                        )
                    # Prefer a non-stale replica as primary
                    primary_loc = None
                    for loc in chunk_meta.locations:
                        if loc.server_id not in chunk_meta.stale_replicas:
                            primary_loc = loc
                            break
                    # If all are stale, use first location
                    if not primary_loc:
                        primary_loc = chunk_meta.locations[0]
                        logger.warning(f"All replicas are stale for chunk {chunk_info.handle}, using {primary_loc.server_id} as primary")
                    lease = self.master.metadata.grant_lease(
                        chunk_info.handle,
                        primary_loc,
                        LEASE_DURATION
                    )
                    # Verify lease is still valid (double-check after granting)
                    if time.time() > lease.expiration:
                        return gfs_pb2.WriteFileResponse(
                            success=False,
                            error_message="Lease expired immediately after grant"
                        )
            
            # Write to primary first
            primary_loc = lease.primary
            bytes_written = 0
            primary_write_success = False
            successful_replicas = 0
            failed_replicas = []
            previous_primary_data = None  # Store previous data for rollback
            
            try:
                # Store previous chunk data from primary for potential rollback
                try:
                    previous_primary_data = self._read_from_chunk_server(
                        primary_loc.address, primary_loc.port,
                        chunk_info.handle, 0, CHUNK_SIZE
                    )
                except Exception as e:
                    logger.warning(f"Failed to read previous data from primary for rollback: {e}")
                    # Try to get from a good replica instead
                    for loc in chunk_meta.locations:
                        if loc.server_id != primary_loc.server_id and loc.server_id not in chunk_meta.stale_replicas:
                            try:
                                previous_primary_data = self._read_from_chunk_server(
                                    loc.address, loc.port,
                                    chunk_info.handle, 0, CHUNK_SIZE
                                )
                                break
                            except:
                                continue
                
                # Write to primary (with retry on version mismatch)
                try:
                    bytes_written = self._write_to_chunk_server(
                        primary_loc.address, primary_loc.port,
                        chunk_info.handle, chunk_offset, data,
                        lease.lease_id, is_primary=True,
                        expected_version=chunk_info.version
                    )
                    primary_write_success = True
                    successful_replicas = 1
                except Exception as e:
                    if "Version mismatch" in str(e):
                        # Sync versions and retry once
                        logger.warning(f"Version mismatch on primary, syncing versions: {e}")
                        self._sync_chunk_versions(chunk_info, chunk_meta)
                        # Retry with updated version
                        bytes_written = self._write_to_chunk_server(
                            primary_loc.address, primary_loc.port,
                            chunk_info.handle, chunk_offset, data,
                            lease.lease_id, is_primary=True,
                            expected_version=chunk_info.version
                        )
                        primary_write_success = True
                        successful_replicas = 1
                    else:
                        raise
                
                # Replicate to secondaries
                secondary_locations = [loc for loc in chunk_meta.locations 
                                     if loc.server_id != primary_loc.server_id]
                
                for sec_loc in secondary_locations:
                    try:
                        self._write_to_chunk_server(
                            sec_loc.address, sec_loc.port,
                            chunk_info.handle, chunk_offset, data,
                            lease.lease_id, is_primary=False,
                            expected_version=chunk_info.version
                        )
                        successful_replicas += 1
                    except Exception as e:
                        if "Version mismatch" in str(e):
                            # Sync versions and retry once
                            logger.warning(f"Version mismatch on secondary {sec_loc.server_id}, syncing: {e}")
                            self._sync_chunk_versions(chunk_info, chunk_meta)
                            # Retry with updated version
                            try:
                                self._write_to_chunk_server(
                                    sec_loc.address, sec_loc.port,
                                    chunk_info.handle, chunk_offset, data,
                                    lease.lease_id, is_primary=False,
                                    expected_version=chunk_info.version
                                )
                                successful_replicas += 1
                            except Exception as retry_error:
                                logger.warning(f"Failed to replicate to {sec_loc.server_id} after sync: {retry_error}")
                                failed_replicas.append(sec_loc)
                                self.master.metadata.mark_stale_replica(
                                    chunk_info.handle, sec_loc.server_id
                                )
                        else:
                            logger.warning(f"Failed to replicate to {sec_loc.server_id}: {e}")
                            failed_replicas.append(sec_loc)
                            # Mark as stale if write fails
                            self.master.metadata.mark_stale_replica(
                                chunk_info.handle, sec_loc.server_id
                            )
                
                # QUORUM REQUIREMENT: Need majority of replicas (at least 2 out of 3)
                total_replicas = len(chunk_meta.locations)
                required_quorum = (total_replicas // 2) + 1
                
                if successful_replicas < required_quorum:
                    # Rollback primary write if quorum not met
                    if primary_write_success:
                        try:
                            logger.warning(f"Quorum not met ({successful_replicas}/{total_replicas}), rolling back primary write")
                            rollback_success = self._rollback_write(
                                primary_loc.address, primary_loc.port,
                                chunk_info.handle, chunk_offset, bytes_written,
                                chunk_info.version, previous_primary_data
                            )
                            if not rollback_success:
                                logger.error("CRITICAL: Rollback failed - data may be inconsistent")
                                # Mark chunk as potentially corrupted
                                self.master.metadata.mark_stale_replica(
                                    chunk_info.handle, primary_loc.server_id
                                )
                        except Exception as rollback_error:
                            logger.error(f"Failed to rollback write: {rollback_error}")
                            # Mark primary as stale since rollback failed
                            self.master.metadata.mark_stale_replica(
                                chunk_info.handle, primary_loc.server_id
                            )
                    
                    # SYNC VERSIONS after failed write to get actual state
                    self._sync_chunk_versions(chunk_info, chunk_meta)
                    
                    # Trigger immediate re-replication for stale replicas
                    with chunk_meta.lock:
                        stale_servers = list(chunk_meta.stale_replicas)
                        if stale_servers:
                            logger.info(f"Triggering re-replication for chunk {chunk_info.handle} due to stale replicas: {stale_servers}")
                            exclude_servers = [loc.server_id for loc in chunk_meta.locations]
                            self.master.fault_tolerance.queue_replication(chunk_info.handle, exclude_servers)
                    
                    return gfs_pb2.WriteFileResponse(
                        success=False,
                        error_message=f"Write failed: quorum not met ({successful_replicas}/{total_replicas} replicas succeeded)"
                    )
                
                # ATOMIC METADATA UPDATE: Update file size and metadata together
                with chunk_meta.lock:
                    # Update chunk metadata first
                    if primary_write_success:
                        chunk_meta.version += 1  # Increment chunk version
                        chunk_meta.size = max(chunk_meta.size, offset + bytes_written)
                    
                    # Then update file metadata
                    new_size = max(file_meta.size, offset + bytes_written)
                    file_meta.size = new_size
                    file_meta.modified_time = int(time.time())
                    # Update chunk info version
                    if primary_write_success:
                        chunk_info.version = chunk_meta.version
                
                # Queue metadata update for synchronization to secondary masters
                if self.master.multi_master and primary_write_success:
                    try:
                        from pb import gfs_pb2 as pb_gfs
                        if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                            update_type = pb_gfs.MetadataUpdate.UpdateType.CHUNK_UPDATED
                        else:
                            update_type = 3  # CHUNK_UPDATED
                        # Include chunk version and size in the update
                        self.master.multi_master.queue_metadata_update(
                            update_type, file_path, chunk_info.handle,
                            chunk_version=chunk_meta.version,
                            chunk_size=chunk_meta.size
                        )
                    except Exception as e:
                        logger.warning(f"Failed to queue metadata update for write: {e}")
                
                return gfs_pb2.WriteFileResponse(
                    success=True,
                    bytes_written=bytes_written
                )
                
            except Exception as e:
                logger.error(f"Write failed: {e}")
                # Rollback primary write if it succeeded
                if primary_write_success:
                    try:
                        rollback_success = self._rollback_write(
                            primary_loc.address, primary_loc.port,
                            chunk_info.handle, chunk_offset, bytes_written,
                            chunk_info.version, previous_primary_data
                        )
                        if not rollback_success:
                            logger.error("CRITICAL: Rollback failed - marking primary as stale")
                            self.master.metadata.mark_stale_replica(
                                chunk_info.handle, primary_loc.server_id
                            )
                    except Exception as rollback_error:
                        logger.error(f"Failed to rollback write: {rollback_error}")
                        self.master.metadata.mark_stale_replica(
                            chunk_info.handle, primary_loc.server_id
                        )
                
                return gfs_pb2.WriteFileResponse(
                    success=False,
                    error_message=str(e)
                )
            
        except Exception as e:
            logger.error(f"WriteFile error: {e}", exc_info=True)
            return gfs_pb2.WriteFileResponse(
                success=False,
                error_message=str(e)
            )
    
    def RecordAppend(self, request, context):
        """Atomically append a record with atomicity guarantees"""
        try:
            file_path = request.file_path
            data = request.data
            
            # Get file metadata
            file_meta = self.master.namespace.get_metadata(file_path)
            if not file_meta:
                return gfs_pb2.RecordAppendResponse(
                    success=False,
                    error_message=f"File not found: {file_path}"
                )
            
            # Get last chunk or create new one
            if not file_meta.chunks:
                # Create first chunk
                chunk_handle = self.master.generate_chunk_handle()
                servers = self.master.select_chunk_servers(DEFAULT_REPLICATION, None)
                
                from master.internal.metadata.metadata import ChunkLocation
                locations = [ChunkLocation(
                    server_id=s.server_id,
                    address=s.address,
                    port=s.port,
                    chunk_handle=chunk_handle,
                    version=1
                ) for s in servers]
                
                chunk_meta = self.master.metadata.create_chunk(chunk_handle, locations)
                self.master.metadata.add_chunk_to_file(file_path, chunk_handle)
                
                from master.internal.namespace.trie import ChunkInfo as NamespaceChunkInfo
                file_meta.chunks.append(NamespaceChunkInfo(
                    handle=chunk_handle,
                    version=1,
                    size=0,
                    index=0
                ))
            
            # Try to append to last chunk
            chunk_info = file_meta.chunks[-1]
            chunk_meta = self.master.metadata.get_chunk_metadata(chunk_info.handle)
            
            # Check if chunk has space
            if chunk_info.size + len(data) > CHUNK_SIZE:
                # Create new chunk
                chunk_handle = self.master.generate_chunk_handle()
                servers = self.master.select_chunk_servers(DEFAULT_REPLICATION, None)
                
                from master.internal.metadata.metadata import ChunkLocation
                locations = [ChunkLocation(
                    server_id=s.server_id,
                    address=s.address,
                    port=s.port,
                    chunk_handle=chunk_handle,
                    version=1
                ) for s in servers]
                
                chunk_meta = self.master.metadata.create_chunk(chunk_handle, locations)
                self.master.metadata.add_chunk_to_file(file_path, chunk_handle)
                
                from master.internal.namespace.trie import ChunkInfo as NamespaceChunkInfo
                chunk_info = NamespaceChunkInfo(
                    handle=chunk_handle,
                    version=1,
                    size=0,
                    index=len(file_meta.chunks)
                )
                file_meta.chunks.append(chunk_info)
                chunk_meta = self.master.metadata.get_chunk_metadata(chunk_handle)
            
            # Grant lease WITH PROPER LOCKING (same as WriteFile)
            with chunk_meta.lock:
                lease = chunk_meta.lease
                current_time = time.time()
                if not lease or current_time > lease.expiration:
                    primary_loc = chunk_meta.locations[0]
                    lease = self.master.metadata.grant_lease(
                        chunk_info.handle,
                        primary_loc,
                        LEASE_DURATION
                    )
            
            # Atomic append: try all replicas, use padding if needed
            primary_loc = lease.primary
            offset = chunk_info.size
            
            # FIXED PADDING LOGIC: Only add padding if we're crossing chunk boundary
            # If data fits in current chunk, no padding needed
            if offset + len(data) <= CHUNK_SIZE:
                # Data fits in current chunk - no padding needed
                data_with_padding = data
                needs_new_chunk = False
                remaining_data = b''
            else:
                # Data doesn't fit - pad to fill current chunk, remainder goes to new chunk
                padding_needed = CHUNK_SIZE - offset
                if padding_needed > 0:
                    padding = b'\x00' * padding_needed
                    data_with_padding = data[:padding_needed] + padding
                    remaining_data = data[padding_needed:]
                else:
                    data_with_padding = b''
                    remaining_data = data
                needs_new_chunk = True
            
            try:
                # Append to primary
                append_offset, bytes_appended = self._append_to_chunk_server(
                    primary_loc.address, primary_loc.port,
                    chunk_info.handle, data_with_padding,
                    lease.lease_id, is_primary=True
                )
                primary_append_success = True
                successful_replicas = 1  # Primary counts as one replica
                failed_replicas = []
                
                # Replicate to secondaries
                secondary_locations = [loc for loc in chunk_meta.locations 
                                     if loc.server_id != primary_loc.server_id]
                
                for sec_loc in secondary_locations:
                    try:
                        self._append_to_chunk_server(
                            sec_loc.address, sec_loc.port,
                            chunk_info.handle, data_with_padding,
                            lease.lease_id, is_primary=False
                        )
                        successful_replicas += 1
                    except Exception as e:
                        logger.warning(f"Failed to replicate append to {sec_loc.server_id}: {e}")
                        failed_replicas.append(sec_loc)
                        self.master.metadata.mark_stale_replica(
                            chunk_info.handle, sec_loc.server_id
                        )
                
                # QUORUM REQUIREMENT: Need majority of replicas (same as WriteFile)
                total_replicas = len(chunk_meta.locations)
                required_quorum = (total_replicas // 2) + 1
                
                if successful_replicas < required_quorum:
                    logger.error(f"RecordAppend quorum not met: {successful_replicas}/{total_replicas}")
                    return gfs_pb2.RecordAppendResponse(
                        success=False,
                        error_message=f"Append failed: quorum not met ({successful_replicas}/{total_replicas} replicas succeeded)"
                    )
                
                # Update file size - use actual data size (not including padding)
                if needs_new_chunk:
                    # Data was split: first part + padding in current chunk
                    actual_data_written = CHUNK_SIZE - offset  # Amount that fit in current chunk
                    file_meta.size = offset + actual_data_written
                    chunk_info.size = CHUNK_SIZE  # Chunk is now full
                    
                    # If there's remaining data, create new chunk and append it
                    if remaining_data:
                        logger.info(f"RecordAppend: {len(remaining_data)} bytes remaining, creating new chunk")
                        # Create new chunk for remaining data
                        new_chunk_handle = self.master.generate_chunk_handle()
                        servers = self.master.select_chunk_servers(DEFAULT_REPLICATION, None)
                        
                        from master.internal.metadata.metadata import ChunkLocation
                        new_locations = [ChunkLocation(
                            server_id=s.server_id,
                            address=s.address,
                            port=s.port,
                            chunk_handle=new_chunk_handle,
                            version=1
                        ) for s in servers]
                        
                        new_chunk_meta = self.master.metadata.create_chunk(new_chunk_handle, new_locations)
                        self.master.metadata.add_chunk_to_file(file_path, new_chunk_handle)
                        
                        from master.internal.namespace.trie import ChunkInfo as NamespaceChunkInfo
                        new_chunk_info = NamespaceChunkInfo(
                            handle=new_chunk_handle,
                            version=1,
                            size=0,
                            index=len(file_meta.chunks)
                        )
                        file_meta.chunks.append(new_chunk_info)
                        
                        # Queue metadata update for new chunk creation
                        if self.master.multi_master:
                            try:
                                from pb import gfs_pb2 as pb_gfs
                                if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                                    update_type = pb_gfs.MetadataUpdate.UpdateType.CHUNK_CREATED
                                else:
                                    update_type = 2  # CHUNK_CREATED
                                self.master.multi_master.queue_metadata_update(
                                    update_type, file_path, new_chunk_handle,
                                    chunk_version=1,
                                    chunk_size=0
                                )
                            except Exception as e:
                                logger.warning(f"Failed to queue metadata update for new chunk in append: {e}")
                        
                        # Grant lease for new chunk
                        with new_chunk_meta.lock:
                            new_primary_loc = new_chunk_meta.locations[0]
                            new_lease = self.master.metadata.grant_lease(
                                new_chunk_handle,
                                new_primary_loc,
                                LEASE_DURATION
                            )
                        
                        # Recursively append remaining data to new chunk
                        try:
                            new_append_offset, new_bytes_appended = self._append_to_chunk_server(
                                new_primary_loc.address, new_primary_loc.port,
                                new_chunk_handle, 0, remaining_data,
                                new_lease.lease_id, is_primary=True
                            )
                            
                            # Replicate to secondaries
                            for sec_loc in [loc for loc in new_locations if loc.server_id != new_primary_loc.server_id]:
                                try:
                                    self._append_to_chunk_server(
                                        sec_loc.address, sec_loc.port,
                                        new_chunk_handle, 0, remaining_data,
                                        new_lease.lease_id, is_primary=False
                                    )
                                except Exception as e:
                                    logger.warning(f"Failed to replicate to {sec_loc.server_id}: {e}")
                            
                            # Update new chunk size
                            new_chunk_info.size = new_bytes_appended
                            file_meta.size += len(remaining_data)
                        except Exception as e:
                            logger.error(f"Failed to append remaining data to new chunk: {e}")
                            return gfs_pb2.RecordAppendResponse(
                                success=False,
                                error_message=f"Failed to append remaining data: {e}"
                            )
                else:
                    # All data fit in current chunk
                    actual_data_written = len(data)
                    file_meta.size = offset + actual_data_written
                chunk_info.size = append_offset + bytes_appended
                
                file_meta.modified_time = int(time.time())
                
                # Queue metadata update for synchronization to secondary masters
                if self.master.multi_master and primary_append_success:
                    try:
                        from pb import gfs_pb2 as pb_gfs
                        if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                            update_type = pb_gfs.MetadataUpdate.UpdateType.CHUNK_UPDATED
                        else:
                            update_type = 3  # CHUNK_UPDATED
                        # Include chunk version and size in the update
                        self.master.multi_master.queue_metadata_update(
                            update_type, file_path, chunk_info.handle,
                            chunk_version=chunk_info.version,
                            chunk_size=chunk_info.size
                        )
                        # Also sync if new chunk was created
                        if needs_new_chunk and remaining_data and 'new_chunk_handle' in locals() and 'new_chunk_info' in locals():
                            if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                                chunk_created_type = pb_gfs.MetadataUpdate.UpdateType.CHUNK_CREATED
                            else:
                                chunk_created_type = 2  # CHUNK_CREATED
                            self.master.multi_master.queue_metadata_update(
                                chunk_created_type, file_path, new_chunk_handle,
                                chunk_version=new_chunk_info.version,
                                chunk_size=new_chunk_info.size
                            )
                    except Exception as e:
                        logger.warning(f"Failed to queue metadata update for append: {e}")
                
                return gfs_pb2.RecordAppendResponse(
                    success=True,
                    offset=offset
                )
                
            except Exception as e:
                logger.error(f"RecordAppend failed: {e}")
                return gfs_pb2.RecordAppendResponse(
                    success=False,
                    error_message=str(e)
                )
            
        except Exception as e:
            logger.error(f"RecordAppend error: {e}", exc_info=True)
            return gfs_pb2.RecordAppendResponse(
                success=False,
                error_message=str(e)
            )
    
    def DeleteFile(self, request, context):
        """Delete a file"""
        try:
            file_path = request.file_path
            
            if not self.master.namespace.exists(file_path):
                return gfs_pb2.DeleteFileResponse(
                    success=False,
                    error_message=f"File not found: {file_path}"
                )
            
            # Get file metadata
            file_meta = self.master.namespace.get_metadata(file_path)
            if file_meta:
                # Delete chunks from chunk servers
                for chunk_info in file_meta.chunks:
                    chunk_meta = self.master.metadata.get_chunk_metadata(chunk_info.handle)
                    if chunk_meta:
                        for loc in chunk_meta.locations:
                            try:
                                self._delete_chunk_from_server(
                                    loc.address, loc.port, chunk_info.handle
                                )
                            except Exception as e:
                                logger.warning(f"Failed to delete chunk from {loc.server_id}: {e}")
            
            # Remove from namespace
            self.master.namespace.delete_path(file_path)
            
            # Queue metadata update for synchronization to secondary masters
            if self.master.multi_master:
                try:
                    from pb import gfs_pb2 as pb_gfs
                    if hasattr(pb_gfs, 'MetadataUpdate') and hasattr(pb_gfs.MetadataUpdate, 'UpdateType'):
                        update_type = pb_gfs.MetadataUpdate.UpdateType.FILE_DELETED
                    else:
                        update_type = 1  # FILE_DELETED
                    self.master.multi_master.queue_metadata_update(
                        update_type, file_path
                    )
                except Exception as e:
                    logger.warning(f"Failed to queue metadata update for file deletion: {e}")
            
            return gfs_pb2.DeleteFileResponse(success=True)
            
        except Exception as e:
            logger.error(f"DeleteFile error: {e}", exc_info=True)
            return gfs_pb2.DeleteFileResponse(
                success=False,
                error_message=str(e)
            )
    
    def ListFiles(self, request, context):
        """List files in a directory"""
        try:
            directory_path = request.directory_path or "/"
            recursive = request.recursive
            
            files = self.master.namespace.list_directory(directory_path, recursive)
            
            return gfs_pb2.ListFilesResponse(
                success=True,
                files=files
            )
            
        except Exception as e:
            logger.error(f"ListFiles error: {e}", exc_info=True)
            return gfs_pb2.ListFilesResponse(
                success=False,
                error_message=str(e)
            )
    
    def GetChunkLocations(self, request, context):
        """Get chunk locations for a file"""
        try:
            file_path = request.file_path
            chunk_index = request.chunk_index
            
            file_meta = self.master.namespace.get_metadata(file_path)
            if not file_meta:
                return gfs_pb2.GetChunkLocationsResponse(
                    success=False,
                    error_message=f"File not found: {file_path}"
                )
            
            if chunk_index >= len(file_meta.chunks):
                return gfs_pb2.GetChunkLocationsResponse(
                    success=False,
                    error_message=f"Chunk index {chunk_index} out of range"
                )
            
            chunk_info = file_meta.chunks[chunk_index]
            chunk_meta = self.master.metadata.get_chunk_metadata(chunk_info.handle)
            if not chunk_meta:
                return gfs_pb2.GetChunkLocationsResponse(
                    success=False,
                    error_message=f"Chunk {chunk_info.handle} not found"
                )
            
            # Convert locations
            locations = []
            primary_location = None
            
            for loc in chunk_meta.locations:
                chunk_loc = gfs_pb2.ChunkLocation(
                    server_address=f"{loc.address}:{loc.port}",
                    port=loc.port,
                    chunk_handle=gfs_pb2.ChunkHandle(
                        handle=loc.chunk_handle,
                        version=loc.version,
                        size=chunk_meta.size
                    )
                )
                locations.append(chunk_loc)
                
                if chunk_meta.lease and chunk_meta.lease.primary.server_id == loc.server_id:
                    primary_location = chunk_loc
            
            # Create lease response
            lease = None
            if chunk_meta.lease:
                lease = gfs_pb2.Lease(
                    lease_id=chunk_meta.lease.lease_id,
                    expiration_time=int(chunk_meta.lease.expiration),
                    primary=primary_location or locations[0] if locations else None
                )
            
            return gfs_pb2.GetChunkLocationsResponse(
                success=True,
                chunk_handle=gfs_pb2.ChunkHandle(
                    handle=chunk_info.handle,
                    version=chunk_meta.version,
                    size=chunk_meta.size
                ),
                locations=locations,
                primary_location=primary_location or (locations[0] if locations else None),
                lease=lease
            )
            
        except Exception as e:
            logger.error(f"GetChunkLocations error: {e}", exc_info=True)
            return gfs_pb2.GetChunkLocationsResponse(
                success=False,
                error_message=str(e)
            )
    
    def GetFileMetadata(self, request, context):
        """Get file metadata"""
        try:
            file_path = request.file_path
            
            file_meta = self.master.namespace.get_metadata(file_path)
            if not file_meta:
                return gfs_pb2.GetFileMetadataResponse(
                    success=False,
                    error_message=f"File not found: {file_path}"
                )
            
            # Convert chunks
            chunk_handles = []
            for chunk_info in file_meta.chunks:
                chunk_handles.append(gfs_pb2.ChunkHandle(
                    handle=chunk_info.handle,
                    version=chunk_info.version,
                    size=chunk_info.size
                ))
            
            metadata = gfs_pb2.FileMetadata(
                file_path=file_meta.path,
                size=file_meta.size,
                created_time=file_meta.created_time,
                modified_time=file_meta.modified_time,
                chunks=chunk_handles,
                permissions=gfs_pb2.FilePermissions(
                    owner=file_meta.owner,
                    group=file_meta.group,
                    mode=int(f"{file_meta.permissions.user}{file_meta.permissions.group}{file_meta.permissions.other}")
                )
            )
            
            return gfs_pb2.GetFileMetadataResponse(
                success=True,
                metadata=metadata
            )
            
        except Exception as e:
            logger.error(f"GetFileMetadata error: {e}", exc_info=True)
            return gfs_pb2.GetFileMetadataResponse(
                success=False,
                error_message=str(e)
            )
    
    def GetMasterList(self, request, context):
        """Get list of all master nodes for client-side load balancing"""
        try:
            # Determine primary master address
            # Priority: Raft leader (actual current leader) > is_primary flag > primary_addr
            # The Raft leader is always the true primary, regardless of is_primary flag
            primary_addr = None
            
            # First, check if we're the Raft leader (this is the authoritative source)
            # If we are the leader, we don't need to query peers - we ARE the primary
            if self.master.raft and self.master.raft.is_leader():
                primary_addr = f"{self.master.address}:{self.master.port}"
                logger.debug(f"Determined primary from Raft leader: {primary_addr}")
                # Skip peer querying - we are the leader, so we know we're primary
            else:
                # We're not the leader - need to find who is
                # But limit peer queries to avoid recursive calls and timeouts
                # Only query a few peers, not all of them
                # If not leader, query ALL peers (including common ports) to find the actual Raft leader
                # Always check common ports first to discover all masters, even if not in peers list
                common_ports = [50060, 50061, 50062]
                all_peers_to_check = []
                # Add common ports first (these are the standard master ports)
                for port in common_ports:
                    addr = f"{self.master.address}:{port}"
                    if addr != f"{self.master.address}:{self.master.port}":  # Don't check self
                        all_peers_to_check.append(addr)
                # Also add any configured peers that aren't in common ports
                if self.master.peers:
                    for peer in self.master.peers:
                        if peer not in all_peers_to_check:
                            all_peers_to_check.append(peer)
                
                # Query all peers to find the actual Raft leader
                # We need to check each peer's Raft leader status directly
                # Query all peers and collect their responses
                peer_responses = {}  # peer_addr -> (primary_master, is_primary)
                
                logger.info(f"Querying {len(all_peers_to_check)} peers to find leader: {all_peers_to_check}")
                for peer_addr in all_peers_to_check:
                    try:
                        logger.debug(f"Attempting to connect to peer {peer_addr}...")
                        channel = grpc.insecure_channel(peer_addr)
                        try:
                            # Wait for channel to be ready (with timeout)
                            grpc.channel_ready_future(channel).result(timeout=1.0)
                            stub = gfs_pb2_grpc.GFSServiceStub(channel)
                            peer_request = gfs_pb2.GetMasterListRequest()
                            logger.debug(f"Calling GetMasterList on {peer_addr}...")
                            peer_response = stub.GetMasterList(peer_request, timeout=3.0)  # Increased timeout to 3s
                            if peer_response.success:
                                peer_responses[peer_addr] = (peer_response.primary_master, peer_response.is_primary)
                                logger.info(f"Peer {peer_addr} reports: primary={peer_response.primary_master}, is_primary={peer_response.is_primary}")
                                # If this peer reports itself as primary, that's the leader
                                if peer_response.is_primary and peer_response.primary_master:
                                    primary_addr = peer_response.primary_master
                                    logger.info(f"Found primary from peer {peer_addr}: {primary_addr} (peer reports itself as primary)")
                                    break
                            else:
                                logger.warning(f"Peer {peer_addr} returned success=False in GetMasterList response")
                        except grpc.FutureTimeoutError:
                            logger.warning(f"Channel not ready for peer {peer_addr} within timeout")
                        except grpc.RpcError as e:
                            logger.warning(f"gRPC error querying peer {peer_addr}: {e.code()} - {e.details()}")
                        except Exception as e:
                            logger.warning(f"Could not query peer {peer_addr}: {type(e).__name__}: {e}")
                        finally:
                            channel.close()
                    except Exception as e:
                        logger.warning(f"Failed to contact peer {peer_addr}: {type(e).__name__}: {e}")
                
                # If we didn't find a peer that reports itself as primary, check if any peer
                # reported a primary_master (they might know who the leader is)
                if not primary_addr and peer_responses:
                    # Find the most commonly reported primary_master
                    from collections import Counter
                    primary_reports = [resp[0] for resp in peer_responses.values() if resp[0]]
                    if primary_reports:
                        primary_counts = Counter(primary_reports)
                        most_common_primary = primary_counts.most_common(1)[0][0]
                        logger.info(f"No peer reported itself as primary, using most commonly reported: {most_common_primary}")
                        primary_addr = most_common_primary
                    else:
                        logger.warning(f"Queried {len(peer_responses)} peers but none reported a primary_master")
                elif not primary_addr:
                    logger.warning(f"Could not query any peers successfully. Tried: {all_peers_to_check}")
            
            # IMPORTANT: Never use is_primary flag as fallback - it might be stale
            # Only use it if we're actually the Raft leader (checked above)
            # If we couldn't find the leader by querying peers, we should NOT return ourselves
            # as primary unless we're actually the Raft leader
            if not primary_addr:
                # Only use our own address if we're actually the Raft leader
                if self.master.raft and self.master.raft.is_leader():
                    primary_addr = f"{self.master.address}:{self.master.port}"
                    logger.info(f"Using self as primary (we are Raft leader): {primary_addr}")
                else:
                    # We're not the leader and couldn't find the leader - log warning
                    logger.warning(f"Could not determine primary master. We are not the leader and could not find leader from peers.")
                    # Still return something to avoid breaking clients, but log it
                    primary_addr = f"{self.master.address}:{self.master.port}"
                    logger.warning(f"Falling back to self as primary (may be incorrect): {primary_addr}")
            
            # Get secondary masters (peers excluding primary)
            secondary_masters = []
            if self.master.peers:
                for peer in self.master.peers:
                    if peer != primary_addr:
                        secondary_masters.append(peer)
            else:
                # If no peers configured, try to discover other masters on common ports
                # This handles the case where servers were started without --peers
                common_ports = [50060, 50061, 50062]
                discovered_masters = set()
                
                for port in common_ports:
                    if port == self.master.port:
                        continue
                    addr = f"{self.master.address}:{port}"
                    try:
                        channel = grpc.insecure_channel(addr)
                        try:
                            stub = gfs_pb2_grpc.GFSServiceStub(channel)
                            request = gfs_pb2.GetMasterListRequest()
                            response = stub.GetMasterList(request, timeout=1.0)
                            if response.success:
                                # Found an active master - add it
                                discovered_masters.add(addr)
                                # Also add any masters it knows about (to get complete list)
                                if response.primary_master and response.primary_master != f"{self.master.address}:{self.master.port}":
                                    discovered_masters.add(response.primary_master)
                                for sec_master in response.secondary_masters:
                                    if sec_master != f"{self.master.address}:{self.master.port}":
                                        discovered_masters.add(sec_master)
                        except Exception:
                            pass
                        finally:
                            channel.close()
                    except Exception:
                        pass
                
                # Add discovered masters as secondaries (excluding primary)
                for master_addr in discovered_masters:
                    if master_addr != primary_addr:
                        secondary_masters.append(master_addr)
                
                # Update self.peers and Raft peers if we discovered new peers (for Raft communication)
                # This helps when servers are started without --peers
                # CRITICAL: If we're the leader, we MUST update peers so we can send heartbeats
                if discovered_masters:
                    new_peers = list(discovered_masters)
                    if not self.master.peers:
                        # First time discovery - update both master and Raft peers
                        self.master.peers = new_peers
                        if self.master.raft:
                            with self.master.raft.lock:
                                self.master.raft.peers = new_peers
                                # If we're the leader, initialize next_index for new peers
                                if self.master.raft.state == self.master.raft.NodeState.LEADER:
                                    for peer in new_peers:
                                        if peer not in self.master.raft.next_index:
                                            self.master.raft.next_index[peer] = len(self.master.raft.log)
                                            self.master.raft.match_index[peer] = -1
                                    logger.info(f"[LEADER] Updated peers list with discovered masters: {self.master.peers} - will start sending heartbeats")
                        else:
                            logger.info(f"Updated peers list with discovered masters: {self.master.peers}")
                    else:
                        # Add any new peers we didn't know about
                        existing_peers_set = set(self.master.peers)
                        new_peers_set = set(new_peers)
                        added_peers = new_peers_set - existing_peers_set
                        if added_peers:
                            self.master.peers.extend(list(added_peers))
                            if self.master.raft:
                                with self.master.raft.lock:
                                    self.master.raft.peers.extend(list(added_peers))
                                    # If we're the leader, initialize next_index for new peers
                                    if self.master.raft.state == self.master.raft.NodeState.LEADER:
                                        for peer in added_peers:
                                            if peer not in self.master.raft.next_index:
                                                self.master.raft.next_index[peer] = len(self.master.raft.log)
                                                self.master.raft.match_index[peer] = -1
                                        logger.info(f"[LEADER] Added new peers: {list(added_peers)} - will start sending heartbeats to them")
                            else:
                                logger.info(f"Added new discovered peers: {list(added_peers)}")
            
            # Check if this master is the primary/leader
            # The Raft leader is always the primary, regardless of is_primary flag
            # This ensures that when leadership changes (e.g., after failover), 
            # The is_primary flag should already be updated by the leader_change_callback
            # But double-check by verifying we're actually the Raft leader
            # This ensures consistency even if the callback hasn't run yet
            is_primary = False
            if self.master.raft and self.master.raft.is_leader():
                is_primary = True
                # Ensure is_primary flag is consistent
                if not self.master.is_primary:
                    logger.info(f"Raft leader detected but is_primary flag was False - updating it")
                    self.master.is_primary = True
            else:
                # We're not the leader - ensure is_primary flag is False
                if self.master.is_primary:
                    logger.info(f"Not Raft leader but is_primary flag was True - updating it to False")
                    self.master.is_primary = False
            
            return gfs_pb2.GetMasterListResponse(
                success=True,
                primary_master=primary_addr,
                secondary_masters=secondary_masters,
                is_primary=is_primary
            )
            
        except Exception as e:
            logger.error(f"GetMasterList error: {e}", exc_info=True)
            return gfs_pb2.GetMasterListResponse(
                success=False,
                error_message=str(e),
                primary_master="",
                secondary_masters=[],
                is_primary=False
            )
    
    def Heartbeat(self, request, context):
        """Handle heartbeat from chunk servers"""
        try:
            server_id = request.chunk_server_id
            address = request.address
            port = request.port
            
            # Convert chunk info
            from master.internal.metadata.metadata import ChunkInfo
            chunks = []
            for chunk in request.chunks:
                chunks.append(ChunkInfo(
                    handle=chunk.chunk_handle,
                    version=chunk.version,
                    size=chunk.size,
                    checksum=chunk.checksum
                ))
            
            # Update heartbeat
            self.master.metadata.update_heartbeat(
                server_id, chunks, request.free_space, request.cpu_usage
            )
            
            # Get pending operations
            operations = self.master.get_pending_operations(server_id)
            
            # Convert operations
            chunk_operations = []
            for op in operations:
                chunk_operations.append(gfs_pb2.ChunkOperation(
                    type=op.type,
                    chunk_handle=op.chunk_handle,
                    target_servers=op.target_servers,
                    source_server=op.source_server
                ))
            
            return gfs_pb2.HeartbeatResponse(
                operations=chunk_operations,
                is_primary=self.master.is_primary or (self.master.raft and self.master.raft.is_leader())
            )
            
        except Exception as e:
            logger.error(f"Heartbeat error: {e}", exc_info=True)
            return gfs_pb2.HeartbeatResponse(
                operations=[],
                is_primary=False
            )
    
    def RegisterChunkServer(self, request, context):
        """Register a new chunk server"""
        try:
            self.master.metadata.register_chunk_server(
                request.chunk_server_id,
                request.address,
                request.port,
                request.total_space
            )
            
            logger.info(f"Registered chunk server: {request.chunk_server_id} at {request.address}:{request.port}")
            
            return gfs_pb2.RegisterChunkServerResponse(
                success=True,
                master_id=self.master.server_id
            )
            
        except Exception as e:
            logger.error(f"RegisterChunkServer error: {e}", exc_info=True)
            return gfs_pb2.RegisterChunkServerResponse(
                success=False,
                error_message=str(e)
            )
    
    def SyncMetadata(self, request, context):
        """Sync metadata between masters"""
        try:
            if not self.master.multi_master:
                return gfs_pb2.SyncMetadataResponse(
                    success=False,
                    error_message="Multi-master not initialized",
                    term=0
                )
            
            term = request.term
            update = request.update
            
            # Apply metadata update via multi-master manager
            self.master.multi_master.apply_metadata_update(update)
            
            logger.debug(f"Applied metadata update from master {request.master_id} (term: {term})")
            
            return gfs_pb2.SyncMetadataResponse(
                success=True,
                term=self.master.raft.get_current_term() if self.master.raft else 0
            )
            
        except Exception as e:
            logger.error(f"SyncMetadata error: {e}", exc_info=True)
            return gfs_pb2.SyncMetadataResponse(
                success=False,
                error_message=str(e),
                term=0
            )
    
    def RequestVote(self, request, context):
        """Handle Raft vote request"""
        try:
            if not self.master.raft:
                return gfs_pb2.RequestVoteResponse(
                    term=0,
                    vote_granted=False
                )
            
            term, vote_granted = self.master.raft.request_vote(
                request.term,
                request.candidate_id,
                request.last_log_index,
                request.last_log_term
            )
            
            return gfs_pb2.RequestVoteResponse(
                term=term,
                vote_granted=vote_granted
            )
            
        except Exception as e:
            logger.error(f"RequestVote error: {e}", exc_info=True)
            return gfs_pb2.RequestVoteResponse(
                term=0,
                vote_granted=False
            )
    
    def AppendEntries(self, request, context):
        """Handle Raft append entries"""
        try:
            if not self.master.raft:
                return gfs_pb2.AppendEntriesResponse(
                    term=0,
                    success=False
                )
            
            # Convert entries - FIXED: Use actual Raft term, not timestamp
            from master.internal.raft.raft import LogEntry
            entries = []
            for idx, entry in enumerate(request.entries):
                entries.append(LogEntry(
                    term=request.term,  # Use the Raft term from request, not timestamp
                    index=request.prev_log_index + 1 + idx,  # Correct index calculation
                    command=entry
                ))
            
            term, success = self.master.raft.append_entries(
                request.term,
                request.leader_id,
                request.prev_log_index,
                request.prev_log_term,
                entries,
                request.leader_commit
            )
            
            return gfs_pb2.AppendEntriesResponse(
                term=term,
                success=success
            )
            
        except Exception as e:
            logger.error(f"AppendEntries error: {e}", exc_info=True)
            return gfs_pb2.AppendEntriesResponse(
                term=0,
                success=False
            )
    
    # Helper methods for chunk server communication
    def _read_from_chunk_server(self, address: str, port: int, 
                                chunk_handle: int, offset: int, length: int) -> Optional[bytes]:
        """Read from a chunk server"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            client = ChunkServerClient(address, port)
            client.connect()
            try:
                data = client.read_chunk(chunk_handle, offset, length)
                return data
            finally:
                client.close()
        except Exception as e:
            logger.error(f"Failed to read from chunk server {address}:{port}: {e}")
            return None
    
    def _sync_chunk_versions(self, chunk_info, chunk_meta):
        """Sync chunk versions from chunk servers to master metadata"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            max_version = chunk_info.version
            
            # Query all chunk servers for their actual versions
            for loc in chunk_meta.locations:
                try:
                    client = ChunkServerClient(loc.address, loc.port)
                    client.connect()
                    try:
                        server_chunk_info = client.get_chunk_info(chunk_info.handle)
                        if server_chunk_info:
                            # Update location version
                            loc.version = server_chunk_info.version
                            max_version = max(max_version, server_chunk_info.version)
                    finally:
                        client.close()
                except Exception as e:
                    logger.warning(f"Failed to get version from {loc.server_id}: {e}")
                    # Keep existing version if query fails
            
            # Update master metadata to highest version found
            with chunk_meta.lock:
                chunk_meta.version = max_version
                chunk_info.version = max_version
                
            logger.debug(f"Synced chunk {chunk_info.handle} versions: master now at version {max_version}")
        except Exception as e:
            logger.error(f"Failed to sync chunk versions: {e}")
    
    def _write_to_chunk_server(self, address: str, port: int,
                              chunk_handle: int, offset: int, data: bytes,
                              lease_id: int, is_primary: bool,
                              expected_version: Optional[int] = None) -> int:
        """Write to a chunk server with version checking and auto-sync"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            client = ChunkServerClient(address, port)
            client.connect()
            try:
                # Check version before writing if expected_version is provided
                if expected_version is not None:
                    chunk_info_server = client.get_chunk_info(chunk_handle)
                    if chunk_info_server:
                        actual_version = chunk_info_server.version
                        if actual_version != expected_version:
                            # Version mismatch - return error, caller should sync and retry
                            raise Exception(f"Version mismatch: expected {expected_version}, got {actual_version}")
                
                bytes_written = client.write_chunk(chunk_handle, offset, data, lease_id, is_primary)
                return bytes_written
            finally:
                client.close()
        except Exception as e:
            logger.error(f"Failed to write to chunk server {address}:{port}: {e}")
            raise
    
    def _rollback_write(self, address: str, port: int, chunk_handle: int,
                      offset: int, bytes_written: int, previous_version: int,
                      previous_data: Optional[bytes] = None) -> bool:
        """Rollback a write by restoring previous data"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            client = ChunkServerClient(address, port)
            client.connect()
            try:
                # If we have previous data, use it; otherwise try to get from a good replica
                if previous_data is None:
                    logger.warning(f"No previous data stored for rollback, cannot restore")
                    return False
                
                # Write back the rolled-back data
                logger.warning(f"Rolling back write to chunk {chunk_handle} at offset {offset}, {bytes_written} bytes")
                
                # Write the restored data back to the chunk server
                # We write the entire previous chunk to restore it properly
                # Use lease_id=0 for rollback operations (chunk server allows this)
                try:
                    # Write back the previous data at offset 0 (full chunk restore)
                    # This restores the chunk to its previous state
                    bytes_restored = client.write_chunk(
                        chunk_handle, 0, previous_data,
                        lease_id=0,  # Special lease_id=0 for rollback
                        is_primary=True
                    )
                    if bytes_restored == len(previous_data):
                        logger.info(f"Successfully rolled back chunk {chunk_handle} to previous state ({len(previous_data)} bytes)")
                        # Note: Version will be incremented by write_chunk, but that's okay
                        # The version sync will correct it, or we can manually decrement if needed
                        # For now, the data is restored which is the critical part
                        return True
                    else:
                        logger.error(f"Rollback incomplete: wrote {bytes_restored} bytes, expected {len(previous_data)}")
                        return False
                except Exception as write_error:
                    logger.error(f"Failed to write rollback data: {write_error}")
                    return False
            finally:
                client.close()
        except Exception as e:
            logger.error(f"Failed to rollback write to {address}:{port}: {e}")
            return False
    
    def _append_to_chunk_server(self, address: str, port: int,
                                chunk_handle: int, data: bytes,
                                lease_id: int, is_primary: bool) -> tuple[int, int]:
        """Append to a chunk server"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            client = ChunkServerClient(address, port)
            client.connect()
            try:
                offset, bytes_appended = client.append_chunk(chunk_handle, data, lease_id, is_primary)
                return (offset, bytes_appended)
            finally:
                client.close()
        except Exception as e:
            logger.error(f"Failed to append to chunk server {address}:{port}: {e}")
            raise
    
    def _delete_chunk_from_server(self, address: str, port: int, chunk_handle: int):
        """Delete chunk from server"""
        try:
            # Chunk deletion would be handled through heartbeat operations
            # or a separate delete RPC call
            logger.info(f"Requesting deletion of chunk {chunk_handle} from {address}:{port}")
        except Exception as e:
            logger.error(f"Failed to delete chunk from server {address}:{port}: {e}")
            raise


"""
Multi-Master: Metadata Synchronization and Failover
"""

import logging
import sys
import os
import threading
import time
from typing import List, Optional, Dict, Any

import grpc

# Add parent directory to path for imports
parent_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

from master.internal.metadata.metadata import MetadataStore
from master.internal.raft.raft import RaftNode

logger = logging.getLogger(__name__)

# Add master directory and pb directory to path for imports
master_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
pb_dir = os.path.join(master_dir, 'pb')

if master_dir not in sys.path:
    sys.path.insert(0, master_dir)
if pb_dir not in sys.path:
    sys.path.insert(0, pb_dir)

# These will be imported once protobuf is generated
try:
    # Import gfs_pb2 and make it available as top-level module
    from pb import gfs_pb2
    sys.modules['gfs_pb2'] = gfs_pb2
    
    # Now import gfs_pb2_grpc
    from pb import gfs_pb2_grpc
except ImportError:
    class Stub:
        pass
    gfs_pb2 = Stub()
    gfs_pb2_grpc = Stub()


class MultiMasterManager:
    """Manages multi-master coordination: sync and failover"""
    
    def __init__(self, master_server, metadata_store: MetadataStore, raft: RaftNode):
        self.master = master_server
        self.metadata = metadata_store
        self.raft = raft
        self.peers: List[str] = master_server.peers
        self.sync_interval = 1.0  # seconds
        self.running = False
        self.sync_lock = threading.Lock()
        self.pending_updates: List[Any] = []
    
    def start(self):
        """Start multi-master manager"""
        self.running = True
        threading.Thread(target=self._sync_worker, daemon=True).start()
        threading.Thread(target=self._failover_monitor, daemon=True).start()
    
    def stop(self):
        """Stop multi-master manager"""
        self.running = False
    
    def queue_metadata_update(self, update_type: int, file_path: str = "", 
                            chunk_handle: int = 0, lease_id: int = 0,
                            chunk_version: int = 0, chunk_size: int = 0):
        """Queue a metadata update for synchronization via Raft log"""
        if not self.raft or not self.raft.is_leader():
            return
        
        try:
            # Get chunk metadata if available to include version and size
            chunk_meta = None
            if chunk_handle > 0:
                chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
            
            # Get file metadata to include file size if available
            file_meta = None
            if file_path:
                file_meta = self.master.namespace.get_metadata(file_path)
            
            # Create chunk handle with version and size
            chunk_handle_obj = None
            if chunk_handle > 0:
                version = chunk_version if chunk_version > 0 else (chunk_meta.version if chunk_meta else 1)
                size = chunk_size if chunk_size > 0 else (chunk_meta.size if chunk_meta else 0)
                
                if hasattr(gfs_pb2, 'ChunkHandle'):
                    chunk_handle_obj = gfs_pb2.ChunkHandle(
                        handle=chunk_handle,
                        version=version,
                        size=size
                    )
                else:
                    # Stub case
                    class ChunkHandleStub:
                        def __init__(self, handle, version, size):
                            self.handle = handle
                            self.version = version
                            self.size = size
                    chunk_handle_obj = ChunkHandleStub(chunk_handle, version, size)
            
            # Create update object
            if hasattr(gfs_pb2, 'MetadataUpdate'):
                update = gfs_pb2.MetadataUpdate(
                    type=update_type,
                    file_path=file_path,
                    chunk=chunk_handle_obj,
                    timestamp=int(time.time())
                )
            else:
                # Stub case
                class UpdateStub:
                    def __init__(self, type, file_path, chunk, timestamp):
                        self.type = type
                        self.file_path = file_path
                        self.chunk = chunk
                        self.timestamp = timestamp
                update = UpdateStub(update_type, file_path, chunk_handle_obj, int(time.time()))
            
            # APPEND TO RAFT LOG FIRST (ensures consistency)
            log_index = self.raft.append_log(update)
            if log_index < 0:
                logger.warning("Failed to append to Raft log (not leader?)")
                return
            
            # Then queue for replication to followers
            with self.sync_lock:
                self.pending_updates.append(update)
                
        except Exception as e:
            logger.error(f"Failed to queue metadata update: {e}")
    
    def _sync_worker(self):
        """Background worker for metadata synchronization"""
        while self.running:
            try:
                time.sleep(self.sync_interval)
                
                if not self.raft or not self.raft.is_leader():
                    continue
                
                if not self.peers:
                    continue
                
                # Get pending updates
                updates = []
                with self.sync_lock:
                    updates = self.pending_updates.copy()
                    self.pending_updates.clear()
                
                if not updates:
                    # No updates to sync - don't log
                    continue
                
                # Sync to all peers
                term = self.raft.get_current_term()
                logger.debug(f"Syncing {len(updates)} metadata updates to {len(self.peers)} peers (term: {term})")
                
                for peer_addr in self.peers:
                    try:
                        self._sync_to_peer(peer_addr, term, updates)
                    except Exception as e:
                        logger.warning(f"Failed to sync to {peer_addr}: {e}")
                
            except Exception as e:
                logger.error(f"Sync worker error: {e}", exc_info=True)
    
    def _sync_to_peer(self, peer_addr: str, term: int, updates: List[Any]):
        """Sync metadata to a peer master"""
        try:
            import sys
            import os
            master_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            pb_dir = os.path.join(master_dir, 'pb')
            if master_dir not in sys.path:
                sys.path.insert(0, master_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            
            from pb import gfs_pb2, gfs_pb2_grpc
            sys.modules['gfs_pb2'] = gfs_pb2
            
            channel = grpc.insecure_channel(peer_addr)
            try:
                stub = gfs_pb2_grpc.GFSServiceStub(channel)
                
                for update in updates:
                    request = gfs_pb2.SyncMetadataRequest(
                        master_id=self.master.server_id,
                        term=term,
                        update=update
                    )
                    try:
                        response = stub.SyncMetadata(request, timeout=5.0)
                        if not response.success:
                            logger.warning(f"Sync to {peer_addr} failed: {response.error_message}")
                    except Exception as e:
                        logger.warning(f"Failed to sync update to {peer_addr}: {e}")
            finally:
                channel.close()
        except Exception as e:
            logger.error(f"Failed to sync to peer {peer_addr}: {e}")
            # Don't raise - allow other peers to be synced
    
    def apply_metadata_update(self, update: Any):
        """Apply a metadata update from another master"""
        try:
            update_type = update.type
            
            # Check if we have the protobuf types available
            if hasattr(gfs_pb2, 'MetadataUpdate') and hasattr(gfs_pb2.MetadataUpdate, 'UpdateType'):
                UpdateType = gfs_pb2.MetadataUpdate.UpdateType
            else:
                # Use integer constants if protobuf not available
                class UpdateType:
                    FILE_CREATED = 0
                    FILE_DELETED = 1
                    CHUNK_CREATED = 2
                    CHUNK_UPDATED = 3
                    LEASE_GRANTED = 4
                    LEASE_REVOKED = 5
            
            if update_type == UpdateType.FILE_CREATED:
                # File creation - need to create file in namespace
                if update.file_path:
                    # Check if file already exists (might have been created locally)
                    if not self.master.namespace.exists(update.file_path):
                        # Create file metadata with chunk info
                        from master.internal.namespace.trie import FileMetadata, ChunkInfo as NamespaceChunkInfo
                        chunk_handle = 0
                        if update.chunk and hasattr(update.chunk, 'handle'):
                            chunk_handle = update.chunk.handle
                        elif hasattr(update, 'chunk_handle'):
                            chunk_handle = update.chunk_handle
                        
                        # Create basic file metadata
                        file_meta = FileMetadata(
                            path=update.file_path,
                            is_directory=False,
                            size=0,
                            created_time=update.timestamp if hasattr(update, 'timestamp') else int(time.time()),
                            modified_time=update.timestamp if hasattr(update, 'timestamp') else int(time.time()),
                            chunks=[NamespaceChunkInfo(
                                handle=chunk_handle,
                                version=1,
                                size=0,
                                index=0
                            )] if chunk_handle > 0 else []
                        )
                        
                        # Create the file in namespace
                        self.master.namespace.create_path(update.file_path, False, file_meta)
                        
                        # Also create chunk metadata if we have chunk handle
                        if chunk_handle > 0:
                            # Add chunk to file_chunks mapping
                            self.metadata.add_chunk_to_file(update.file_path, chunk_handle)
                            
                            # Try to get chunk locations from metadata store (might not exist yet)
                            chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
                            if not chunk_meta:
                                # Create basic chunk metadata (locations will be discovered via heartbeats)
                                from master.internal.metadata.metadata import ChunkLocation
                                # Create chunk with empty locations - locations will be discovered when chunk servers send heartbeats
                                self.metadata.create_chunk(chunk_handle, [])
                        
                        logger.info(f"Applied FILE_CREATED update: {update.file_path} with chunk {chunk_handle}")
                    else:
                        logger.debug(f"File {update.file_path} already exists in namespace, skipping creation")
            elif update_type == UpdateType.FILE_DELETED:
                # File deletion
                if update.file_path:
                    # Get file metadata to clean up chunks
                    file_meta = self.master.namespace.get_metadata(update.file_path)
                    if file_meta:
                        # Clean up file_chunks mapping
                        with self.metadata.file_chunks_lock:
                            if update.file_path in self.metadata.file_chunks:
                                del self.metadata.file_chunks[update.file_path]
                    
                    # Delete from namespace
                    self.master.namespace.delete_path(update.file_path)
                    logger.info(f"Applied FILE_DELETED: Deleted file {update.file_path}")
            elif update_type == UpdateType.CHUNK_CREATED:
                # Chunk creation - add chunk to file metadata
                if update.file_path and update.chunk and hasattr(update.chunk, 'handle'):
                    chunk_handle = update.chunk.handle
                    # Get file metadata
                    file_meta = self.master.namespace.get_metadata(update.file_path)
                    if file_meta:
                        # Check if chunk already exists in file
                        chunk_exists = False
                        for chunk_info in file_meta.chunks:
                            if chunk_info.handle == chunk_handle:
                                chunk_exists = True
                                break
                        
                        if not chunk_exists:
                            # Add chunk to file metadata
                            from master.internal.namespace.trie import ChunkInfo as NamespaceChunkInfo
                            chunk_version = update.chunk.version if hasattr(update.chunk, 'version') else 1
                            chunk_size = update.chunk.size if hasattr(update.chunk, 'size') else 0
                            file_meta.chunks.append(NamespaceChunkInfo(
                                handle=chunk_handle,
                                version=chunk_version,
                                size=chunk_size,
                                index=len(file_meta.chunks)
                            ))
                            
                            # Also add to metadata store's file_chunks mapping
                            self.metadata.add_chunk_to_file(update.file_path, chunk_handle)
                            
                            # Create chunk metadata if it doesn't exist (without locations - they'll be discovered)
                            chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
                            if not chunk_meta:
                                from master.internal.metadata.metadata import ChunkLocation
                                # Create chunk with empty locations (locations will be discovered via heartbeats)
                                self.metadata.create_chunk(chunk_handle, [])
                            
                            logger.info(f"Applied CHUNK_CREATED: Added chunk {chunk_handle} to file {update.file_path}")
                    else:
                        logger.warning(f"CHUNK_CREATED: File {update.file_path} not found in namespace")
            elif update_type == UpdateType.CHUNK_UPDATED:
                # Chunk update - update version, size, and file metadata
                if update.file_path and update.chunk and hasattr(update.chunk, 'handle'):
                    chunk_handle = update.chunk.handle
                    chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
                    
                    # Create chunk metadata if it doesn't exist
                    if not chunk_meta:
                        from master.internal.metadata.metadata import ChunkLocation
                        chunk_meta = self.metadata.create_chunk(chunk_handle, [])
                        # Also add to file_chunks mapping if not already there
                        self.metadata.add_chunk_to_file(update.file_path, chunk_handle)
                        logger.debug(f"CHUNK_UPDATED: Created missing chunk metadata for {chunk_handle}")
                    
                    # Update chunk metadata
                    if hasattr(update.chunk, 'version'):
                        chunk_meta.version = update.chunk.version
                    if hasattr(update.chunk, 'size'):
                        chunk_meta.size = update.chunk.size
                    
                    # Update file metadata
                    file_meta = self.master.namespace.get_metadata(update.file_path)
                    if file_meta:
                        # Update or add chunk info in file metadata
                        chunk_found = False
                        for chunk_info in file_meta.chunks:
                            if chunk_info.handle == chunk_handle:
                                if hasattr(update.chunk, 'version'):
                                    chunk_info.version = update.chunk.version
                                if hasattr(update.chunk, 'size'):
                                    chunk_info.size = update.chunk.size
                                chunk_found = True
                                break
                        
                        # If chunk not in file metadata, add it
                        if not chunk_found:
                            from master.internal.namespace.trie import ChunkInfo as NamespaceChunkInfo
                            chunk_version = update.chunk.version if hasattr(update.chunk, 'version') else 1
                            chunk_size = update.chunk.size if hasattr(update.chunk, 'size') else 0
                            file_meta.chunks.append(NamespaceChunkInfo(
                                handle=chunk_handle,
                                version=chunk_version,
                                size=chunk_size,
                                index=len(file_meta.chunks)
                            ))
                            logger.debug(f"CHUNK_UPDATED: Added missing chunk {chunk_handle} to file metadata")
                        
                        # Update file size and modified time
                        # File size is sum of all chunk sizes
                        total_size = sum(c.size for c in file_meta.chunks)
                        file_meta.size = total_size
                        if hasattr(update, 'timestamp'):
                            file_meta.modified_time = update.timestamp
                        
                        logger.debug(f"Applied CHUNK_UPDATED: Updated chunk {chunk_handle} in file {update.file_path}")
                    else:
                        logger.warning(f"CHUNK_UPDATED: File {update.file_path} not found in namespace")
            elif update_type == UpdateType.LEASE_GRANTED:
                # Lease granted
                if update.lease:
                    # Lease already granted
                    pass
            elif update_type == UpdateType.LEASE_REVOKED:
                # Lease revoked
                if update.lease and hasattr(update.lease, 'lease_id'):
                    self.metadata.revoke_lease(update.lease.lease_id)
            
            logger.debug(f"Applied metadata update: {update_type}")
            
        except Exception as e:
            logger.error(f"Failed to apply metadata update: {e}", exc_info=True)
    
    def _failover_monitor(self):
        """Monitor for failover conditions"""
        while self.running:
            try:
                time.sleep(5)  # Check every 5 seconds
                
                if not self.raft:
                    continue
                
                # Check if we should become leader
                if not self.raft.is_leader() and self.master.is_primary:
                    # Check if primary is down
                    try:
                        channel = grpc.insecure_channel(self.master.primary_addr)
                        stub = gfs_pb2_grpc.GFSServiceStub(channel)
                        # Simple health check using ListFiles on root
                        request = gfs_pb2.ListFilesRequest(directory_path="/", recursive=False)
                        stub.ListFiles(request, timeout=2.0)
                    except Exception:
                        logger.warning("Primary master appears to be down (health check failed)")
                        # If we are a secondary and primary is down, we might want to trigger election
                        # But Raft should handle this automatically via heartbeat timeout
                        pass
                
            except Exception as e:
                logger.error(f"Failover monitor error: {e}", exc_info=True)
    
    def get_read_master(self) -> Optional[str]:
        """Get a master for read load balancing"""
        if not self.peers:
            return None
        
        # Simple round-robin (could be improved with load metrics)
        # For now, return first peer
        return self.peers[0] if self.peers else None


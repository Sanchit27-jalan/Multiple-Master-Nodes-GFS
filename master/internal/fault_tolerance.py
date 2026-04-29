"""
Fault Tolerance: Re-replication and Stale Replica Detection
"""

import logging
import sys
import os
import threading
import time
from typing import List, Dict, Set

# Add parent directory to path for imports
parent_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

from master.internal.metadata.metadata import MetadataStore, ChunkMetadata, ChunkServerInfo

logger = logging.getLogger(__name__)


class FaultToleranceManager:
    """Manages fault tolerance: re-replication and stale replica detection"""
    
    def __init__(self, metadata_store: MetadataStore, master_server):
        self.metadata = metadata_store
        self.master = master_server
        self.replication_lock = threading.Lock()
        self.replication_queue: List[tuple[int, List[str]]] = []  # (chunk_handle, exclude_servers)
        self.running = False
    
    def start(self):
        """Start fault tolerance manager"""
        self.running = True
        threading.Thread(target=self._replication_worker, daemon=True).start()
        threading.Thread(target=self._stale_detection_worker, daemon=True).start()
    
    def stop(self):
        """Stop fault tolerance manager"""
        self.running = False
    
    def check_replication(self):
        """Check all chunks for replication issues"""
        chunks = []
        with self.metadata.chunks_lock:
            chunks = list(self.metadata.chunks.values())
        
        for chunk_meta in chunks:
            with chunk_meta.lock:
                # Check if replication is needed
                if len(chunk_meta.locations) < 3:
                    exclude = [loc.server_id for loc in chunk_meta.locations]
                    self.queue_replication(chunk_meta.handle, exclude)
                
                # Check for stale replicas
                self._check_stale_replicas(chunk_meta)
    
    def queue_replication(self, chunk_handle: int, exclude_servers: List[str]):
        """Queue a chunk for re-replication"""
        with self.replication_lock:
            # Avoid duplicates
            for existing_handle, existing_exclude in self.replication_queue:
                if existing_handle == chunk_handle:
                    return
            self.replication_queue.append((chunk_handle, exclude_servers))
    
    def _replication_worker(self):
        """Background worker for re-replication"""
        while self.running:
            try:
                time.sleep(2)  # Check every 2 seconds
                
                with self.replication_lock:
                    if not self.replication_queue:
                        continue
                    
                    chunk_handle, exclude = self.replication_queue.pop(0)
                
                self._replicate_chunk(chunk_handle, exclude)
                
            except Exception as e:
                logger.error(f"Replication worker error: {e}", exc_info=True)
    
    def _replicate_chunk(self, chunk_handle: int, exclude_servers: List[str]):
        """Replicate a chunk to maintain replication factor"""
        chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
        if not chunk_meta:
            return
        
        current_replicas = len(chunk_meta.locations)
        needed = 3 - current_replicas
        
        if needed <= 0:
            return
        
        # Select new servers
        try:
            new_servers = self.master.select_chunk_servers(needed, exclude_servers)
        except ValueError as e:
            logger.error(f"Failed to select servers for replication: {e}")
            # Re-queue for later
            self.queue_replication(chunk_handle, exclude_servers)
            return
        
        # Find a source server (prefer one that's not in exclude list)
        source_loc = None
        for loc in chunk_meta.locations:
            if loc.server_id not in exclude_servers:
                source_loc = loc
                break
        
        if not source_loc:
            logger.error(f"No valid source server for chunk {chunk_handle}")
            return
        
        # Replicate to new servers
        for server in new_servers:
            try:
                self._clone_chunk_to_server(
                    chunk_handle, source_loc, server, chunk_meta.version
                )
                
                # Add to chunk metadata
                # ChunkLocation is already imported at top
                from master.internal.metadata.metadata import ChunkLocation
                new_location = ChunkLocation(
                    server_id=server.server_id,
                    address=server.address,
                    port=server.port,
                    chunk_handle=chunk_handle,
                    version=chunk_meta.version
                )
                
                with chunk_meta.lock:
                    chunk_meta.locations.append(new_location)
                
                logger.info(f"Replicated chunk {chunk_handle} to {server.server_id}")
                
            except Exception as e:
                logger.error(f"Failed to replicate chunk {chunk_handle} to {server.server_id}: {e}")
    
    def _clone_chunk_to_server(self, chunk_handle: int, source_loc, target_server, version: int):
        """Clone chunk from source to target server"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            client = ChunkServerClient(target_server.address, target_server.port)
            client.connect()
            try:
                source_addr = f"{source_loc.address}:{source_loc.port}"
                success = client.clone_chunk(chunk_handle, source_addr, version)
                if not success:
                    raise Exception("Clone failed")
            finally:
                client.close()
        except Exception as e:
            logger.error(f"Failed to clone chunk: {e}")
            raise
    
    def _stale_detection_worker(self):
        """Background worker for stale replica detection"""
        while self.running:
            try:
                time.sleep(10)  # Check every 10 seconds
                self._detect_stale_replicas()
            except Exception as e:
                logger.error(f"Stale detection worker error: {e}", exc_info=True)
    
    def _detect_stale_replicas(self):
        """Detect and mark stale replicas"""
        chunks = []
        with self.metadata.chunks_lock:
            chunks = list(self.metadata.chunks.values())
        
        for chunk_meta in chunks:
            with chunk_meta.lock:
                if len(chunk_meta.locations) < 2:
                    continue
                
                # Get version from each location
                versions: Dict[str, int] = {}
                for loc in chunk_meta.locations:
                    try:
                        version = self._get_chunk_version(loc)
                        versions[loc.server_id] = version
                    except Exception as e:
                        logger.warning(f"Failed to get version from {loc.server_id}: {e}")
                        # Mark as potentially stale
                        self.metadata.mark_stale_replica(chunk_meta.handle, loc.server_id)
                
                # Find max version
                if not versions:
                    continue
                
                max_version = max(versions.values())
                
                # Mark replicas with lower versions as stale
                for server_id, version in versions.items():
                    if version < max_version:
                        self.metadata.mark_stale_replica(chunk_meta.handle, server_id)
                        logger.info(f"Marked replica on {server_id} as stale (version {version} < {max_version})")
    
    def _get_chunk_version(self, location) -> int:
        """Get chunk version from a location"""
        try:
            from master.internal.grpc_client import ChunkServerClient
            client = ChunkServerClient(location.address, location.port)
            client.connect()
            try:
                # Would use GetChunkInfo RPC
                # For now, return location version
                return location.version
            finally:
                client.close()
        except Exception as e:
            logger.error(f"Failed to get chunk version: {e}")
            raise
    
    def _check_stale_replicas(self, chunk_meta: ChunkMetadata):
        """Check for stale replicas and trigger immediate re-replication"""
        if not chunk_meta.stale_replicas:
            return
        
        # Get current version
        current_version = chunk_meta.version
        
        # Check each stale replica and immediately trigger re-replication
        for server_id in list(chunk_meta.stale_replicas):  # Copy list to avoid modification during iteration
            # Find the location
            stale_loc = None
            for loc in chunk_meta.locations:
                if loc.server_id == server_id:
                    stale_loc = loc
                    break
            
            if stale_loc and stale_loc.version < current_version:
                logger.warning(f"Stale replica detected: {server_id} has version {stale_loc.version}, current is {current_version}")
                # Immediately queue re-replication
                exclude = [server_id]
                self.queue_replication(chunk_meta.handle, exclude)
                
                # Note: In production, would wait for new replica before removing old one
                # For now, keep it but mark as stale - it will be excluded from reads
    
    def handle_chunk_server_failure(self, server_id: str):
        """Handle chunk server failure"""
        logger.warning(f"Handling chunk server failure: {server_id}")
        
        # Find all chunks on this server
        chunks_to_replicate: Set[int] = set()
        
        servers = self.metadata.get_chunk_servers()
        for server in servers:
            if server.server_id == server_id:
                with server.lock:
                    for chunk_handle in server.chunks.keys():
                        chunks_to_replicate.add(chunk_handle)
        
        # Queue re-replication for all affected chunks
        for chunk_handle in chunks_to_replicate:
            chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
            if chunk_meta:
                exclude = [loc.server_id for loc in chunk_meta.locations]
                self.queue_replication(chunk_handle, exclude)


"""
GFS Chunk Server Implementation
"""

import asyncio
import hashlib
import logging
import os
import shutil
import threading
import time
import uuid
from typing import Dict, List, Optional

import grpc
from concurrent import futures

# These will be imported once protobuf is generated
# from pb import gfs_pb2, gfs_pb2_grpc

logger = logging.getLogger(__name__)


class Chunk:
    """Represents a chunk stored on this server"""
    def __init__(self, handle: int, version: int = 1, size: int = 0, 
                 checksum: str = "", data: bytes = b""):
        self.handle = handle
        self.version = version
        self.size = size
        self.checksum = checksum
        self.data = data
        self.lock = threading.RLock()


class ChunkInfo:
    """Chunk information for heartbeat"""
    def __init__(self, handle: int, version: int, size: int, checksum: str):
        self.handle = handle
        self.version = version
        self.size = size
        self.checksum = checksum


class ChunkServer:
    """GFS Chunk Server"""
    def __init__(self, server_id: str, address: str, port: int, 
                 data_dir: str, master_addr: str):
        self.server_id = server_id
        self.address = address
        self.port = port
        self.data_dir = data_dir
        self.master_addr = master_addr

        # Ensure data directory exists
        os.makedirs(data_dir, exist_ok=True)

        # Local storage
        self.chunks: Dict[int, Chunk] = {}
        self.chunks_lock = threading.RLock()

        # gRPC server
        self.grpc_server: Optional[grpc.Server] = None

        # Master connection
        self.master_conn: Optional[grpc.Channel] = None

        # State
        self.lock = threading.RLock()
        self.running = False

        # Heartbeat
        self.heartbeat_interval = 5.0  # seconds
        self.heartbeat_task: Optional[asyncio.Task] = None
        self.heartbeat_thread: Optional[threading.Thread] = None
        self.is_registered = False
        
        # Master discovery - track all known masters for failover
        self.known_masters: List[str] = [master_addr]  # Start with initial master
        self.current_leader: Optional[str] = None
        self.leader_discovery_interval = 5.0  # Discover leader every 5 seconds (more frequent)
        self.last_leader_discovery = 0.0

    def compute_checksum(self, data: bytes) -> str:
        """Compute SHA256 checksum of data"""
        return hashlib.sha256(data).hexdigest()

    def read_chunk(self, chunk_handle: int, offset: int, length: int) -> tuple[Optional[bytes], int, str]:
        """Read data from a chunk"""
        with self.chunks_lock:
            chunk = self.chunks.get(chunk_handle)
            if not chunk:
                return None, 0, ""

        with chunk.lock:
            if offset < 0 or offset >= chunk.size:
                return None, chunk.version, chunk.checksum

            end = min(offset + length, chunk.size)
            data = chunk.data[offset:end]
            return data, chunk.version, chunk.checksum

    def write_chunk(self, chunk_handle: int, offset: int, data: bytes, 
                   lease_id: int, is_primary: bool, expected_version: Optional[int] = None) -> int:
        """Write data to a chunk with lease and version validation"""
        with self.chunks_lock:
            if chunk_handle not in self.chunks:
                # Create new chunk
                chunk = Chunk(handle=chunk_handle, version=1)
                self.chunks[chunk_handle] = chunk
            else:
                chunk = self.chunks[chunk_handle]

        with chunk.lock:
            # IMPROVED LEASE VALIDATION: Check lease_id and validate with master if possible
            # Allow lease_id=0 for rollback operations
            if is_primary:
                if lease_id < 0:
                    raise ValueError(f"Invalid lease_id {lease_id} for primary write")
                # lease_id=0 is allowed for rollback operations
                
                # In full implementation, would query master to validate lease expiration
                # For now, we rely on master to send valid leases
                # Master should include lease expiration in write request (would need proto update)
            
            # ATOMIC VERSION CHECK: Check version immediately before write
            # This minimizes race condition window
            if expected_version is not None and chunk.version != expected_version:
                raise ValueError(
                    f"Version conflict: expected {expected_version}, but chunk is at version {chunk.version}"
                )
            
            # If not primary, just write locally
            if not is_primary:
                # For secondary replicas, write at offset
                # CRITICAL: Secondaries must update version to match primary's new version
                # The expected_version parameter tells us what version the primary is at
                # After writing, we should update to match (version will be expected_version + 1 after primary write)
                # But since we're writing as secondary, we update to the version that will be after this write
                # Actually, the master will tell us the new version via expected_version check
                # After successful write, we update version to expected_version (which is the version before write)
                # Then increment to match primary's new version
                required_size = offset + len(data)
                if required_size > len(chunk.data):
                    # Extend data
                    chunk.data = chunk.data.ljust(required_size, b'\x00')
                chunk.data = chunk.data[:offset] + data + chunk.data[offset + len(data):]
                chunk.size = len(chunk.data)
                
                # Update version to match primary's new version
                # Primary increments version, so secondary should match
                # If expected_version is provided and matches, we know primary is at expected_version+1
                if expected_version is not None:
                    # Primary wrote and is now at expected_version + 1
                    # Secondary should update to match
                    chunk.version = expected_version + 1
                else:
                    # No version check, just increment to stay in sync (shouldn't happen in normal flow)
                    chunk.version += 1
                
                chunk.checksum = self.compute_checksum(chunk.data)
                # Save to disk immediately
                self._save_chunk_to_disk(chunk)
                return len(data)

            # Primary: write and update version
            # Special case: lease_id=0 is for rollback operations - don't increment version
            is_rollback = (lease_id == 0)
            
            if is_rollback and offset == 0:
                # ROLLBACK: Replace entire chunk with previous data and truncate to exact size
                # This ensures we restore the exact previous state
                chunk.data = data
                chunk.size = len(data)
            else:
                # Normal write: write at offset
                required_size = offset + len(data)
                if required_size > len(chunk.data):
                    chunk.data = chunk.data.ljust(required_size, b'\x00')
                chunk.data = chunk.data[:offset] + data + chunk.data[offset + len(data):]
                chunk.size = len(chunk.data)
            
            # Only increment version for normal writes, not rollbacks
            if not is_rollback:
                chunk.version += 1
            # For rollback, we're restoring previous data, so version should remain or be corrected by master
            
            chunk.checksum = self.compute_checksum(chunk.data)
            # Save to disk immediately
            self._save_chunk_to_disk(chunk)

            return len(data)

    def append_chunk(self, chunk_handle: int, data: bytes, 
                    lease_id: int, is_primary: bool) -> tuple[int, int]:
        """Append data to a chunk"""
        with self.chunks_lock:
            if chunk_handle not in self.chunks:
                chunk = Chunk(handle=chunk_handle, version=1)
                self.chunks[chunk_handle] = chunk
            else:
                chunk = self.chunks[chunk_handle]

        with chunk.lock:
            offset = chunk.size
            chunk.data += data
            chunk.size = len(chunk.data)

            # CRITICAL: Both primary and secondaries must update version to stay in sync
            # Primary increments version, secondaries should match
            if is_primary:
                chunk.version += 1
            else:
                # Secondary: increment version to match primary's new version
                # Primary will increment, so secondary should also increment
                chunk.version += 1
            
            chunk.checksum = self.compute_checksum(chunk.data)
            # Save to disk immediately
            self._save_chunk_to_disk(chunk)

            return offset, len(data)

    def clone_chunk(self, chunk_handle: int, source_server: str, version: int) -> bool:
        """Clone a chunk from another server"""
        try:
            # Parse source address
            if ':' in source_server:
                host, port = source_server.split(':')
            else:
                host = source_server
                port = 50051  # Default chunk server port
            
            # Connect to source server
            channel = grpc.insecure_channel(f"{host}:{port}")
            try:
                # Import protobuf
                import sys
                import os
                current_dir = os.path.dirname(os.path.abspath(__file__))
                pb_dir = os.path.join(current_dir, 'pb')
                if pb_dir not in sys.path:
                    sys.path.insert(0, pb_dir)
                    
                from pb import gfs_pb2, gfs_pb2_grpc
                stub = gfs_pb2_grpc.ChunkServerServiceStub(channel)
                
                # Read entire chunk
                request = gfs_pb2.ReadChunkRequest(
                    chunk_handle=chunk_handle,
                    offset=0,
                    length=-1  # Read all
                )
                
                response = stub.ReadChunk(request, timeout=10.0)
                
                if not response.success:
                    logger.error(f"Failed to read chunk {chunk_handle} from {source_server}: {response.error_message}")
                    return False
                
                # Save locally
                with self.chunks_lock:
                    chunk = Chunk(
                        handle=chunk_handle,
                        version=version,
                        size=len(response.data),
                        checksum=response.checksum,
                        data=response.data
                    )
                    self.chunks[chunk_handle] = chunk
                    self._save_chunk_to_disk(chunk)
                
                logger.info(f"Successfully cloned chunk {chunk_handle} from {source_server} (size: {len(response.data)})")
                return True
                
            finally:
                channel.close()
                
        except Exception as e:
            logger.error(f"Failed to clone chunk {chunk_handle} from {source_server}: {e}")
            return False

    def get_chunk_info(self, chunk_handle: int) -> Optional[Chunk]:
        """Get information about a chunk"""
        with self.chunks_lock:
            return self.chunks.get(chunk_handle)

    def get_all_chunks(self) -> List[ChunkInfo]:
        """Get all chunks on this server"""
        with self.chunks_lock:
            chunks = []
            for chunk in self.chunks.values():
                with chunk.lock:
                    chunks.append(ChunkInfo(
                        handle=chunk.handle,
                        version=chunk.version,
                        size=chunk.size,
                        checksum=chunk.checksum
                    ))
            return chunks

    async def _discover_current_leader(self):
        """Discover the current leader master using GetMasterList"""
        try:
            import sys
            import os
            current_dir = os.path.dirname(os.path.abspath(__file__))
            pb_dir = os.path.join(current_dir, 'pb')
            
            parent_dir = os.path.dirname(current_dir)
            if parent_dir not in sys.path:
                sys.path.insert(0, parent_dir)
            if current_dir not in sys.path:
                sys.path.insert(0, current_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            
            from pb import gfs_pb2, gfs_pb2_grpc
            
            # Try all known masters to find the current leader
            masters_to_try = self.known_masters.copy()
            # Also try common master ports
            common_ports = [50060, 50061, 50062]
            for port in common_ports:
                addr = f"localhost:{port}"
                if addr not in masters_to_try:
                    masters_to_try.append(addr)
            
            # Query all masters and find the one that reports itself as primary (Raft leader)
            # We need to check all masters because a non-leader might not know who the leader is yet
            leader_candidates = {}  # master_addr -> primary_master from response
            
            for master_addr in masters_to_try:
                try:
                    if ':' in master_addr:
                        master_host, master_port = master_addr.split(':')
                    else:
                        master_host = master_addr
                        master_port = 50060
                    
                    channel = grpc.insecure_channel(f"{master_host}:{master_port}")
                    try:
                        stub = gfs_pb2_grpc.GFSServiceStub(channel)
                        request = gfs_pb2.GetMasterListRequest()
                        response = stub.GetMasterList(request, timeout=2.0)
                        
                        if response.success:
                            # If this master reports itself as primary (Raft leader), it's the leader
                            if response.is_primary and response.primary_master:
                                # This master is the leader - use it immediately
                                new_leader = response.primary_master
                                if new_leader != self.current_leader:
                                    logger.info(f"[LEADER DISCOVERY] Discovered new leader: {new_leader} (was: {self.current_leader})")
                                    self.current_leader = new_leader
                                    # Update master_addr to use the current leader
                                    self.master_addr = new_leader
                                    # Update known masters
                                    if new_leader not in self.known_masters:
                                        self.known_masters.append(new_leader)
                                    # Add all secondary masters to known list
                                    for sec_master in response.secondary_masters:
                                        if sec_master not in self.known_masters:
                                            self.known_masters.append(sec_master)
                                self.last_leader_discovery = time.time()
                                return
                            # If this master is not primary, it might know who the primary is
                            # Store the primary_master it reports (if any)
                            if response.primary_master:
                                leader_candidates[master_addr] = response.primary_master
                    except Exception as e:
                        logger.debug(f"Could not get master list from {master_addr}: {e}")
                    finally:
                        channel.close()
                except Exception as e:
                    logger.debug(f"Failed to contact {master_addr}: {e}")
            
            # If we didn't find a master that reports itself as primary, check if any master
            # reported a primary_master (they might know who the leader is)
            if not self.current_leader and leader_candidates:
                # Use the most common primary_master reported by non-leader masters
                from collections import Counter
                primary_counts = Counter(leader_candidates.values())
                if primary_counts:
                    most_common_primary = primary_counts.most_common(1)[0][0]
                    logger.info(f"[LEADER DISCOVERY] No master reported itself as primary, using most commonly reported: {most_common_primary}")
                    self.current_leader = most_common_primary
                    self.master_addr = most_common_primary
                    if most_common_primary not in self.known_masters:
                        self.known_masters.append(most_common_primary)
                    self.last_leader_discovery = time.time()
                    return
            
            # If we couldn't find a leader, try to use the current leader if we have one
            if self.current_leader:
                logger.debug(f"Could not discover new leader, using existing: {self.current_leader}")
            else:
                logger.warning("Could not discover current leader from any master")
        except Exception as e:
            logger.error(f"Error discovering current leader: {e}")

    def register_with_master(self) -> bool:
        """Register with master server - ALWAYS uses current leader"""
        try:
            # ALWAYS discover current leader before registration
            if not self.current_leader:
                logger.info("No current leader known, discovering before registration...")
                asyncio.run(self._discover_current_leader())
                if not self.current_leader:
                    logger.warning("Could not discover current leader for registration.")
                    return False
            
            # Import protobuf modules
            import sys
            import os
            current_dir = os.path.dirname(os.path.abspath(__file__))
            pb_dir = os.path.join(current_dir, 'pb')
            
            # Add parent directory (Project) to path
            parent_dir = os.path.dirname(current_dir)
            if parent_dir not in sys.path:
                sys.path.insert(0, parent_dir)
                
            if current_dir not in sys.path:
                sys.path.insert(0, current_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            
            from pb import gfs_pb2, gfs_pb2_grpc
            sys.modules['gfs_pb2'] = gfs_pb2
            
            # ALWAYS use current leader - we already discovered it above
            if not self.current_leader:
                logger.error("No current leader available for registration")
                return False
            target_master = self.current_leader
            
            # Parse master address
            if ':' in target_master:
                master_host, master_port = target_master.split(':')
            else:
                master_host = target_master
                master_port = 50060
            
            # Get total space
            total_space = shutil.disk_usage(self.data_dir).total
            
            channel = grpc.insecure_channel(f"{master_host}:{master_port}")
            try:
                stub = gfs_pb2_grpc.GFSServiceStub(channel)
                
                request = gfs_pb2.RegisterChunkServerRequest(
                    chunk_server_id=self.server_id,
                    address=self.address,
                    port=self.port,
                    total_space=total_space
                )
                
                response = stub.RegisterChunkServer(request, timeout=5.0)
                
                if response.success:
                    logger.info(f"Successfully registered with master {response.master_id}")
                    return True
                else:
                    logger.error(f"Failed to register with master: {response.error_message}")
                    return False
                    
            finally:
                channel.close()
                
        except Exception as e:
            logger.error(f"Failed to register with master: {e}")
            return False

    async def send_heartbeat(self):
        """Send heartbeat to master"""
        while self.running:
            try:
                # Discover current leader periodically or if we don't have one
                current_time = time.time()
                if (not self.current_leader or 
                    current_time - self.last_leader_discovery > self.leader_discovery_interval):
                    logger.info("Refreshing leader discovery...")
                    await self._discover_current_leader()
                
                if not self.is_registered:
                    logger.info("Not registered with master, attempting registration...")
                    # Discover leader before registration
                    if not self.current_leader:
                        await self._discover_current_leader()
                    if self.register_with_master():
                        self.is_registered = True
                    else:
                        # Registration failed - try to discover new leader immediately
                        logger.warning("Registration failed - refreshing leader discovery")
                        self.current_leader = None
                        self.last_leader_discovery = 0.0  # Force immediate re-discovery
                        await asyncio.sleep(2)
                        continue
                
                # Try to send heartbeat
                heartbeat_success = await self._send_heartbeat_to_master()
                if not heartbeat_success:
                    # Heartbeat failed - leader might have changed, refresh immediately
                    logger.warning("Heartbeat failed - refreshing leader discovery immediately")
                    self.current_leader = None
                    self.last_leader_discovery = 0.0  # Force immediate re-discovery
                    await asyncio.sleep(2)
                    continue
                
                await asyncio.sleep(self.heartbeat_interval)
            except Exception as e:
                logger.error(f"Heartbeat loop error: {e}", exc_info=True)
                self.current_leader = None  # Clear leader on error to force re-discovery
                self.last_leader_discovery = 0.0  # Force immediate re-discovery
                await asyncio.sleep(2)

    async def _send_heartbeat_to_master(self) -> bool:
        """Send heartbeat to master via gRPC. Returns True if successful, False otherwise."""
        if not self.current_leader:
            logger.warning("Cannot send heartbeat: no current master leader known.")
            return False
        
        try:
            # Get all chunks
            chunks = self.get_all_chunks()

            # Get free space
            stat = shutil.disk_usage(self.data_dir)
            free_space = stat.free

            # Make actual gRPC call to master
            import sys
            import os
            current_dir = os.path.dirname(os.path.abspath(__file__))
            pb_dir = os.path.join(current_dir, 'pb')
            
            # Add parent directory (Project) to path
            parent_dir = os.path.dirname(current_dir)
            if parent_dir not in sys.path:
                sys.path.insert(0, parent_dir)
                
            if current_dir not in sys.path:
                sys.path.insert(0, current_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            
            from pb import gfs_pb2, gfs_pb2_grpc
            sys.modules['gfs_pb2'] = gfs_pb2
            
            # Use current leader if available, otherwise fall back to master_addr
            target_master = self.current_leader if self.current_leader else self.master_addr
            
            # Parse master address
            if ':' in target_master:
                master_host, master_port = target_master.split(':')
            else:
                master_host = target_master
                master_port = 50060
            
            channel = grpc.insecure_channel(f"{master_host}:{master_port}")
            try:
                stub = gfs_pb2_grpc.GFSServiceStub(channel)
                
                # Convert chunks to protobuf format
                chunk_infos = []
                for chunk in chunks:
                    chunk_infos.append(gfs_pb2.ChunkInfo(
                        chunk_handle=chunk.handle,
                        version=chunk.version,
                        size=chunk.size,
                        checksum=chunk.checksum
                    ))
                
                # Create heartbeat request
                request = gfs_pb2.HeartbeatRequest(
                    chunk_server_id=self.server_id,
                    address=self.address,
                    port=self.port,
                    chunks=chunk_infos,
                    free_space=free_space,
                    cpu_usage=0.0  # Would get from system in real implementation
                )
                
                # Send heartbeat with timeout
                response = stub.Heartbeat(request, timeout=5.0)
                
                if response.success:
                    # Process operations from master
                    if response.operations:
                        logger.info(f"Received {len(response.operations)} operations from master")
                        # Process operations (re-replication, deletion, etc.)
                        # This would be handled by the master's get_pending_operations
                    
                    logger.info(f"Sent heartbeat to {target_master}: {len(chunks)} chunks, {free_space} free space")
                    return True
                else:
                    logger.warning(f"Heartbeat failed: {response.error_message}")
                    return False
            finally:
                channel.close()
        except Exception as e:
            logger.warning(f"Failed to send heartbeat to {target_master}: {e}")
            return False

    def load_chunks_from_disk(self):
        """Load chunks from data directory"""
        if not os.path.exists(self.data_dir):
            return

        for filename in os.listdir(self.data_dir):
            filepath = os.path.join(self.data_dir, filename)
            if os.path.isdir(filepath):
                continue

            # Parse chunk handle from filename
            try:
                if filename.startswith("chunk_"):
                    chunk_handle = int(filename.split("_")[1])
                else:
                    continue
            except ValueError:
                continue

            # Read chunk data
            try:
                with open(filepath, 'rb') as f:
                    data = f.read()
            except Exception as e:
                logger.error(f"Failed to read chunk {chunk_handle}: {e}")
                continue

            # Try to load version from metadata file if it exists
            version = 1  # Default version
            metadata_file = os.path.join(self.data_dir, f"chunk_{chunk_handle}.meta")
            if os.path.exists(metadata_file):
                try:
                    with open(metadata_file, 'r') as f:
                        import json
                        metadata = json.load(f)
                        version = metadata.get('version', 1)
                except Exception as e:
                    logger.warning(f"Failed to load chunk metadata for {chunk_handle}: {e}")
            
            chunk = Chunk(
                handle=chunk_handle,
                version=version,  # Load from metadata if available
                size=len(data),
                data=data,
                checksum=self.compute_checksum(data)
            )

            with self.chunks_lock:
                self.chunks[chunk_handle] = chunk

        logger.info(f"Loaded {len(self.chunks)} chunks from disk")

    def _save_chunk_to_disk(self, chunk: Chunk):
        """Save a single chunk to disk with metadata"""
        filename = os.path.join(self.data_dir, f"chunk_{chunk.handle}")
        metadata_file = os.path.join(self.data_dir, f"chunk_{chunk.handle}.meta")
        try:
            # Save chunk data
            with open(filename, 'wb') as f:
                f.write(chunk.data)
            
            # Save chunk metadata (version, size, checksum)
            import json
            metadata = {
                'version': chunk.version,
                'size': chunk.size,
                'checksum': chunk.checksum
            }
            with open(metadata_file, 'w') as f:
                json.dump(metadata, f)
        except Exception as e:
            logger.error(f"Failed to save chunk {chunk.handle} to disk: {e}")

    def save_chunks_to_disk(self):
        """Save all chunks to disk with metadata"""
        with self.chunks_lock:
            for handle, chunk in self.chunks.items():
                with chunk.lock:
                    self._save_chunk_to_disk(chunk)

    def start(self):
        """Start the chunk server"""
        with self.lock:
            if self.running:
                raise RuntimeError("Server already running")
            self.running = True

        # Load existing chunks from disk
        self.load_chunks_from_disk()

        # Discover current leader BEFORE registration
        logger.info(f"Chunk server {self.server_id} discovering current leader before registration...")
        asyncio.run(self._discover_current_leader())
        if self.current_leader:
            logger.info(f"Chunk server {self.server_id} discovered leader: {self.current_leader}")
        else:
            logger.warning(f"Chunk server {self.server_id} could not discover leader, will retry during registration")

        # Register with master (will use current_leader if discovered)
        if self.register_with_master():
            self.is_registered = True
            logger.info(f"Chunk server {self.server_id} registered with master {self.current_leader}")

        # Start heartbeat in a separate thread with its own event loop
        def run_heartbeat_loop():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                logger.info(f"Starting heartbeat loop for chunk server {self.server_id}")
                # Create and schedule the heartbeat task
                task = loop.create_task(self.send_heartbeat())
                # Run the event loop until the task completes (which happens when self.running becomes False)
                loop.run_until_complete(task)
            except Exception as e:
                logger.error(f"Heartbeat loop error: {e}", exc_info=True)
            finally:
                loop.close()
        
        self.heartbeat_thread = threading.Thread(target=run_heartbeat_loop, daemon=True)
        self.heartbeat_thread.start()
        logger.info(f"Heartbeat thread started for chunk server {self.server_id}")

        # Start gRPC server
        self.grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        
        # Register services
        try:
            # Add chunkserver directory and pb directory to path for imports
            import sys
            import os
            chunkserver_dir = os.path.dirname(os.path.abspath(__file__))
            pb_dir = os.path.join(chunkserver_dir, 'pb')
            
            if chunkserver_dir not in sys.path:
                sys.path.insert(0, chunkserver_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            
            # Import gfs_pb2 first and make it available as top-level module
            # (gfs_pb2_grpc does 'import gfs_pb2', so it needs to be in sys.modules)
            from pb import gfs_pb2
            sys.modules['gfs_pb2'] = gfs_pb2
            
            # Now import gfs_pb2_grpc (which will find gfs_pb2 in sys.modules)
            from pb import gfs_pb2_grpc
            
            # Import service implementation - need to add parent directory to path
            parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            chunkserver_dir = os.path.dirname(os.path.abspath(__file__))
            
            if parent_dir not in sys.path:
                sys.path.insert(0, parent_dir)
            if chunkserver_dir not in sys.path:
                sys.path.insert(0, chunkserver_dir)
                
            from chunkserver.internal.service.chunk_service import ChunkServerServiceImpl
            gfs_pb2_grpc.add_ChunkServerServiceServicer_to_server(
                ChunkServerServiceImpl(self), self.grpc_server
            )
            logger.info("Registered ChunkServerService")
        except ImportError as e:
            logger.warning(f"Protobuf code not generated yet. Run 'make proto' first. Error: {e}")
        except Exception as e:
            logger.error(f"Failed to register services: {e}")

        listen_addr = f"{self.address}:{self.port}"
        self.grpc_server.add_insecure_port(listen_addr)

        logger.info(f"Chunk server {self.server_id} starting on {listen_addr}")

        # Start server in background
        self.grpc_server.start()

        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop()

    def stop(self):
        """Stop the chunk server"""
        with self.lock:
            if not self.running:
                return
            self.running = False

        # Stop heartbeat - the thread will exit when self.running is False
        # The heartbeat loop checks self.running, so it will exit naturally

        # Save chunks to disk
        self.save_chunks_to_disk()

        # Close master connection
        if self.master_conn:
            self.master_conn.close()

        # Stop gRPC server
        if self.grpc_server:
            self.grpc_server.stop(grace=5)


def generate_server_id() -> str:
    """Generate a unique server ID"""
    return str(uuid.uuid4())[:8]


if __name__ == "__main__":
    import argparse

    logging.basicConfig(level=logging.INFO)

    parser = argparse.ArgumentParser(description="GFS Chunk Server")
    parser.add_argument("--port", type=int, default=50051, help="Port to listen on")
    parser.add_argument("--server-id", type=str, default="", help="Chunk server ID")
    parser.add_argument("--data-dir", type=str, default="./data", help="Data directory for chunks")
    parser.add_argument("--master-addr", type=str, default="localhost:50060", help="Master server address")
    parser.add_argument("--address", type=str, default="localhost", help="Address to bind to")

    args = parser.parse_args()

    # Generate server ID if not provided
    server_id = args.server_id or generate_server_id()
    logger.info(f"Generated server ID: {server_id}")

    # Create chunk server
    chunk_server = ChunkServer(
        server_id=server_id,
        address=args.address,
        port=args.port,
        data_dir=args.data_dir,
        master_addr=args.master_addr
    )

    try:
        chunk_server.start()
    except KeyboardInterrupt:
        logger.info("Shutting down chunk server...")
        chunk_server.stop()


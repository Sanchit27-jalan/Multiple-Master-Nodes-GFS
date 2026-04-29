"""
Metadata management for GFS
"""

from typing import Dict, List, Optional
import threading
import time
from dataclasses import dataclass, field


@dataclass
class ChunkLocation:
    """Represents where a chunk is stored"""
    server_id: str
    address: str
    port: int
    chunk_handle: int
    version: int = 1


@dataclass
class Lease:
    """Represents a write lease for a chunk"""
    lease_id: int
    chunk_handle: int
    primary: ChunkLocation
    expiration: float
    version: int = 1


@dataclass
class ChunkMetadata:
    """Stores metadata for a chunk"""
    handle: int
    version: int = 1
    size: int = 0
    locations: List[ChunkLocation] = field(default_factory=list)
    lease: Optional[Lease] = None
    stale_replicas: List[str] = field(default_factory=list)
    lock: threading.RLock = field(default_factory=threading.RLock)


@dataclass
class ChunkInfo:
    """Chunk information on a server"""
    handle: int
    version: int
    size: int
    checksum: str


@dataclass
class ChunkServerInfo:
    """Information about a chunk server"""
    server_id: str
    address: str
    port: int
    last_heartbeat: float
    free_space: int
    total_space: int
    cpu_usage: float
    chunks: Dict[int, ChunkInfo] = field(default_factory=dict)
    lock: threading.RLock = field(default_factory=threading.RLock)


class OperationType:
    """Chunk operation types"""
    REPLICATE = 0
    DELETE = 1
    UPDATE_VERSION = 2


@dataclass
class ChunkOperation:
    """Represents an operation to be performed on a chunk"""
    type: int  # OperationType
    chunk_handle: int
    target_servers: List[str] = field(default_factory=list)
    source_server: str = ""


class MetadataStore:
    """Manages all file system metadata"""
    def __init__(self):
        # Chunk metadata: chunk_handle -> ChunkMetadata
        self.chunks: Dict[int, ChunkMetadata] = {}
        self.chunks_lock = threading.RLock()

        # File to chunks mapping: file_path -> [chunk_handles]
        self.file_chunks: Dict[str, List[int]] = {}
        self.file_chunks_lock = threading.RLock()

        # Chunk server registry: server_id -> ChunkServerInfo
        self.chunk_servers: Dict[str, ChunkServerInfo] = {}
        self.servers_lock = threading.RLock()

        # Lease management
        self.leases: Dict[int, Lease] = {}
        self.leases_lock = threading.RLock()
        self.next_lease_id = 1
        self.lease_lock = threading.Lock()

    def register_chunk_server(self, server_id: str, address: str, port: int, total_space: int) -> None:
        """Register a new chunk server"""
        import logging
        logger = logging.getLogger(__name__)
        
        with self.servers_lock:
            current_time = time.time()
            # If server already exists, update it; otherwise create new
            if server_id in self.chunk_servers:
                server = self.chunk_servers[server_id]
                server.address = address
                server.port = port
                server.total_space = total_space
                server.free_space = total_space
                # Update heartbeat on re-registration to mark server as alive
                server.last_heartbeat = current_time
                logger.debug(f"Updated existing chunk server {server_id}: free_space={total_space}, last_heartbeat={current_time}")
            else:
                self.chunk_servers[server_id] = ChunkServerInfo(
                    server_id=server_id,
                    address=address,
                    port=port,
                    last_heartbeat=current_time,  # Set to current time on registration so server is immediately available
                    total_space=total_space,
                    free_space=total_space,
                    cpu_usage=0.0
                )
                logger.info(f"Registered new chunk server {server_id}: total_space={total_space}, free_space={total_space}, last_heartbeat={current_time}")

    def remove_chunk_server(self, server_id: str) -> None:
        """Remove a chunk server from the registry"""
        import logging
        logger = logging.getLogger(__name__)
        
        with self.servers_lock:
            if server_id in self.chunk_servers:
                del self.chunk_servers[server_id]
                logger.info(f"Removed chunk server {server_id} from registry")

    def update_heartbeat(self, server_id: str, chunks: List[ChunkInfo], 
                       free_space: int, cpu_usage: float) -> None:
        """Update heartbeat from a chunk server"""
        with self.servers_lock:
            if server_id not in self.chunk_servers:
                return

            server = self.chunk_servers[server_id]
            server.last_heartbeat = time.time()
            server.free_space = free_space
            server.cpu_usage = cpu_usage

            # Update chunk information
            with server.lock:
                server.chunks = {chunk.handle: chunk for chunk in chunks}

    def get_chunk_servers(self) -> List[ChunkServerInfo]:
        """Get all registered chunk servers"""
        with self.servers_lock:
            return list(self.chunk_servers.values())

    def get_chunk_metadata(self, handle: int) -> Optional[ChunkMetadata]:
        """Retrieve metadata for a chunk"""
        with self.chunks_lock:
            return self.chunks.get(handle)

    def create_chunk(self, handle: int, locations: List[ChunkLocation]) -> ChunkMetadata:
        """Create a new chunk with specified locations"""
        with self.chunks_lock:
            chunk = ChunkMetadata(
                handle=handle,
                version=1,
                locations=locations
            )
            self.chunks[handle] = chunk
            return chunk

    def add_chunk_to_file(self, file_path: str, chunk_handle: int) -> None:
        """Add a chunk to a file's chunk list"""
        with self.file_chunks_lock:
            if file_path not in self.file_chunks:
                self.file_chunks[file_path] = []
            self.file_chunks[file_path].append(chunk_handle)

    def get_file_chunks(self, file_path: str) -> List[int]:
        """Get all chunk handles for a file"""
        with self.file_chunks_lock:
            return self.file_chunks.get(file_path, [])

    def grant_lease(self, chunk_handle: int, primary: ChunkLocation, 
                   duration: float = 60.0) -> Lease:
        """Grant a write lease for a chunk"""
        with self.lease_lock:
            lease_id = self.next_lease_id
            self.next_lease_id += 1

        lease = Lease(
            lease_id=lease_id,
            chunk_handle=chunk_handle,
            primary=primary,
            expiration=time.time() + duration
        )

        with self.leases_lock:
            self.leases[lease_id] = lease

        with self.chunks_lock:
            if chunk_handle in self.chunks:
                self.chunks[chunk_handle].lease = lease

        return lease

    def get_lease(self, lease_id: int) -> Optional[Lease]:
        """Retrieve a lease by ID"""
        with self.leases_lock:
            return self.leases.get(lease_id)

    def revoke_lease(self, lease_id: int) -> None:
        """Revoke a lease"""
        with self.leases_lock:
            if lease_id in self.leases:
                lease = self.leases[lease_id]
                del self.leases[lease_id]

                # Update chunk metadata
                with self.chunks_lock:
                    if lease.chunk_handle in self.chunks:
                        self.chunks[lease.chunk_handle].lease = None

    def cleanup_expired_leases(self) -> None:
        """Remove expired leases"""
        with self.leases_lock:
            now = time.time()
            expired = [lease_id for lease_id, lease in self.leases.items() 
                      if now > lease.expiration]
            
            for lease_id in expired:
                lease = self.leases[lease_id]
                del self.leases[lease_id]

                # Update chunk metadata
                with self.chunks_lock:
                    if lease.chunk_handle in self.chunks:
                        self.chunks[lease.chunk_handle].lease = None

    def mark_stale_replica(self, chunk_handle: int, server_id: str) -> None:
        """Mark a replica as stale"""
        with self.chunks_lock:
            if chunk_handle in self.chunks:
                chunk = self.chunks[chunk_handle]
                if server_id not in chunk.stale_replicas:
                    chunk.stale_replicas.append(server_id)

    def get_available_servers(self, min_space: int, exclude: Optional[List[str]] = None) -> List[ChunkServerInfo]:
        """Get servers that are alive and have space"""
        import logging
        logger = logging.getLogger(__name__)
        
        with self.servers_lock:
            exclude_set = set(exclude or [])
            available = []
            timeout = 15.0  # seconds - increased to match health check timeout
            grace_period = 30.0  # Give newly registered servers 30 seconds grace period
            now = time.time()

            logger.info(f"get_available_servers: checking {len(self.chunk_servers)} servers, min_space={min_space}, timeout={timeout}")

            for server in self.chunk_servers.values():
                if server.server_id in exclude_set:
                    logger.debug(f"Server {server.server_id} excluded")
                    continue
                
                # Check if server is alive (has sent heartbeat within timeout)
                # last_heartbeat is set on registration, so newly registered servers are immediately available
                time_since_heartbeat = now - server.last_heartbeat
                
                # For newly registered servers (registered within grace period), allow them even if no heartbeat yet
                # After grace period, require regular heartbeats
                if time_since_heartbeat > timeout:
                    # Check if server was recently registered (within grace period)
                    # If it was registered recently but hasn't sent heartbeat, still allow it
                    if time_since_heartbeat > grace_period:
                        logger.debug(f"Server {server.server_id} timed out (last heartbeat: {time_since_heartbeat:.1f}s ago, beyond grace period)")
                        continue  # Server is dead or hasn't sent heartbeat
                    else:
                        logger.info(f"Server {server.server_id} within grace period (registered {time_since_heartbeat:.1f}s ago, allowing)")
                
                if server.free_space < min_space:
                    logger.warning(f"Server {server.server_id} has insufficient space ({server.free_space} < {min_space})")
                    continue
                
                logger.info(f"Server {server.server_id} is available (free_space={server.free_space}, last_heartbeat={time_since_heartbeat:.1f}s ago)")
                available.append(server)

            logger.info(f"get_available_servers: found {len(available)} available servers out of {len(self.chunk_servers)} total")
            return available


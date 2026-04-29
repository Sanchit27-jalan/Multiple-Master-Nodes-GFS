"""
GFS Master Server Implementation
"""

import asyncio
import logging
import random
import sys
import os
import threading
import time
import uuid
from typing import List, Optional

import grpc
from concurrent import futures

# Add parent directory to path for imports
parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

# Add master directory to path
master_dir = os.path.dirname(os.path.abspath(__file__))
if master_dir not in sys.path:
    sys.path.insert(0, master_dir)

from master.internal.namespace.trie import NamespaceTrie, FileMetadata, ChunkInfo as NamespaceChunkInfo
from master.internal.metadata.metadata import (
    MetadataStore, ChunkLocation, ChunkServerInfo, ChunkOperation, OperationType
)
from master.internal.raft.raft import RaftNode
from master.internal.fault_tolerance import FaultToleranceManager
from master.internal.multi_master import MultiMasterManager
from master.internal.load_balancer import LoadBalancer
from master.internal.enhancements import ACLManager, SnapshotManager, QuotaManager

# These will be imported once protobuf is generated
# from pb import gfs_pb2, gfs_pb2_grpc

logger = logging.getLogger(__name__)


class MasterServer:
    """GFS Master Server"""
    def __init__(self, server_id: str, address: str, port: int, 
                 is_primary: bool = False, primary_addr: str = "", 
                 peers: Optional[List[str]] = None):
        self.server_id = server_id
        self.address = address
        self.port = port
        self.is_primary = is_primary
        self.primary_addr = primary_addr
        self.peers = peers or []

        # Components
        self.namespace = NamespaceTrie()
        self.metadata = MetadataStore()
        self.raft: Optional[RaftNode] = None
        
        # Enhanced components
        self.fault_tolerance: Optional[FaultToleranceManager] = None
        self.multi_master: Optional[MultiMasterManager] = None
        self.load_balancer: Optional[LoadBalancer] = None
        self.acl_manager = ACLManager()
        self.snapshot_manager = SnapshotManager(self.metadata, self.namespace)
        self.quota_manager = QuotaManager()

        # gRPC server
        self.grpc_server: Optional[grpc.Server] = None

        # State
        self.lock = threading.RLock()
        self.running = False
        self.current_term = 0  # Raft current term (will be learned from peers or set for primary)
        self.start_time = time.time()  # Track start time for election delay

        # Chunk handle generation
        self.next_chunk_handle = 1
        self.chunk_handle_lock = threading.Lock()

    def generate_chunk_handle(self) -> int:
        """Generate a new unique chunk handle"""
        with self.chunk_handle_lock:
            handle = self.next_chunk_handle
            self.next_chunk_handle += 1
            return handle

    def select_chunk_servers(self, replication_factor: int, 
                           exclude: Optional[List[str]] = None) -> List[ChunkServerInfo]:
        """Select chunk servers for replication"""
        exclude = exclude or []
        min_space = 64 * 1024 * 1024  # 64MB minimum
        available = self.metadata.get_available_servers(min_space, exclude)
        
        logger.info(f"select_chunk_servers: need {replication_factor}, found {len(available)} available servers (min_space={min_space})")
        if available:
            for server in available:
                logger.info(f"  Available server: {server.server_id} (free_space={server.free_space}, last_heartbeat={time.time() - server.last_heartbeat:.1f}s ago)")

        if len(available) < replication_factor:
            all_servers = self.metadata.get_chunk_servers()
            logger.warning(f"Not enough available chunk servers: need {replication_factor}, have {len(available)}")
            logger.warning(f"Total registered servers: {len(all_servers)}")
            for server in all_servers:
                time_since_heartbeat = time.time() - server.last_heartbeat
                logger.warning(f"  Server {server.server_id}: free_space={server.free_space}, last_heartbeat={time_since_heartbeat:.1f}s ago, alive={time_since_heartbeat <= 15.0}")
            raise ValueError(f"Not enough available chunk servers: need {replication_factor}, have {len(available)}")

        # Select servers (simple random selection)
        selected = []
        used = set()

        while len(selected) < replication_factor and len(selected) < len(available):
            server = random.choice(available)
            if server.server_id not in used:
                selected.append(server)
                used.add(server.server_id)

        return selected

    def get_pending_operations(self, server_id: str) -> List[ChunkOperation]:
        """Get pending operations for a chunk server"""
        operations = []

        # Check for chunks that need re-replication
        servers = self.metadata.get_chunk_servers()
        for server in servers:
            if server.server_id == server_id:
                with server.lock:
                    for chunk_handle in server.chunks.keys():
                        chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
                        if chunk_meta:
                            # Check if replication is needed
                            if len(chunk_meta.locations) < 3:
                                operations.append(ChunkOperation(
                                    type=OperationType.REPLICATE,
                                    chunk_handle=chunk_handle,
                                    target_servers=[]
                                ))

        return operations

    def check_chunk_server_health(self):
        """Check health of chunk servers"""
        servers = self.metadata.get_chunk_servers()
        timeout = 15.0  # seconds - increased to allow for heartbeat interval (5s) + network delay
        cleanup_timeout = 60.0  # Remove servers that have been down for more than 60 seconds
        now = time.time()

        for server in servers:
            time_since_heartbeat = now - server.last_heartbeat
            # Check if server is dead (hasn't sent heartbeat within timeout)
            # last_heartbeat is set on registration, so we check all servers
            if time_since_heartbeat > timeout:
                if time_since_heartbeat > cleanup_timeout:
                    # Server has been down for too long - remove it completely
                    logger.info(f"Removing stale chunk server {server.server_id} (down for {time_since_heartbeat:.1f}s)")
                    self.metadata.remove_chunk_server(server.server_id)
                else:
                    # Server recently went down - initiate re-replication
                    logger.warning(f"Chunk server {server.server_id} appears to be down (last heartbeat: {time_since_heartbeat:.1f}s ago), initiating re-replication")
                    self.handle_chunk_server_failure(server.server_id)

    def handle_chunk_server_failure(self, server_id: str):
        """Handle chunk server failure"""
        servers = self.metadata.get_chunk_servers()

        for server in servers:
            if server.server_id == server_id:
                with server.lock:
                    for chunk_handle in server.chunks.keys():
                        self.replicate_chunk(chunk_handle, [server_id])

    def replicate_chunk(self, chunk_handle: int, exclude: List[str]):
        """Replicate a chunk to maintain replication factor"""
        chunk_meta = self.metadata.get_chunk_metadata(chunk_handle)
        if not chunk_meta:
            return

        # Count current replicas
        current_replicas = len(chunk_meta.locations)
        needed = 3 - current_replicas

        if needed <= 0:
            return

        # Select new servers
        exclude_ids = exclude.copy()
        for loc in chunk_meta.locations:
            exclude_ids.append(loc.server_id)

        try:
            new_servers = self.select_chunk_servers(needed, exclude_ids)
            for server in new_servers:
                logger.info(f"Replicating chunk {chunk_handle} to server {server.server_id}")
                
                # Pick a source server (randomly from existing locations)
                if not chunk_meta.locations:
                    logger.warning(f"No source replicas available for chunk {chunk_handle}")
                    continue
                    
                source_loc = random.choice(chunk_meta.locations)
                source_addr = f"{source_loc.server_address}:{source_loc.port}"
                
                # Connect to target server
                target_addr = f"{server.address}:{server.port}"
                channel = grpc.insecure_channel(target_addr)
                try:
                    # Import protobuf
                    from pb import gfs_pb2, gfs_pb2_grpc
                    stub = gfs_pb2_grpc.ChunkServerServiceStub(channel)
                    
                    request = gfs_pb2.CloneChunkRequest(
                        chunk_handle=chunk_handle,
                        source_server=source_addr,
                        version=chunk_meta.version
                    )
                    
                    # Async call to avoid blocking master
                    future = stub.CloneChunk.future(request, timeout=10.0)
                    
                    def callback(f, s_id=server.server_id, ch=chunk_handle):
                        try:
                            resp = f.result()
                            if resp.success:
                                logger.info(f"Successfully replicated chunk {ch} to {s_id}")
                            else:
                                logger.error(f"Failed to replicate chunk {ch} to {s_id}: {resp.error_message}")
                        except Exception as e:
                            logger.error(f"Replication RPC failed for {ch} to {s_id}: {e}")
                            
                    future.add_done_callback(callback)
                    
                except Exception as e:
                    logger.error(f"Failed to initiate replication for {chunk_handle} to {server.server_id}: {e}")
                    
        except ValueError as e:
            logger.error(f"Failed to select servers for replication: {e}")

    def sync_metadata_to_secondaries(self):
        """Sync metadata to secondary masters - only called by leader"""
        # Only sync if we're the leader (Raft leader, not just primary flag)
        if not self.raft or not self.raft.is_leader():
            return
        
        if not self.multi_master:
            return
        
        if not self.peers:
            return
        
        # Multi-master manager handles the actual sync in background worker
        # This method is kept for compatibility but actual sync happens in _sync_worker

    async def run_background_tasks(self):
        """Run background tasks"""
        while self.running:
            await asyncio.sleep(5)
            # Only check health if we're the leader
            if self.raft and self.raft.is_leader():
                self.check_chunk_server_health()
                # Periodically discover new peers if we're the leader
                # This ensures we discover new servers that join the cluster
                if not self.peers or len(self.peers) < 2:  # If we have fewer than 2 peers, try to discover more
                    discovered_peers = self._discover_all_peers()
                    if discovered_peers:
                        existing_peers_set = set(self.peers)
                        new_peers = [p for p in discovered_peers if p not in existing_peers_set]
                        if new_peers:
                            logger.info(f"[LEADER] Discovered new peers during background task: {new_peers}")
                            self.peers.extend(new_peers)
                            with self.raft.lock:
                                self.raft.peers.extend(new_peers)
                                for peer in new_peers:
                                    if peer not in self.raft.next_index:
                                        self.raft.next_index[peer] = len(self.raft.log)
                                        self.raft.match_index[peer] = -1
            # Note: Metadata sync is handled by multi_master._sync_worker
            # No need to call sync_metadata_to_secondaries here

    async def cleanup_expired_leases(self):
        """Cleanup expired leases"""
        while self.running:
            await asyncio.sleep(1)
            self.metadata.cleanup_expired_leases()

    def _check_for_active_primary(self, addresses_to_check: Optional[List[str]] = None) -> Optional[str]:
        """Check if there's an active primary master at given addresses"""
        addresses = addresses_to_check or self.peers
        if not addresses:
            return None
        
        # Try to contact each address to see if there's an active primary
        for addr in addresses:
            try:
                channel = grpc.insecure_channel(addr)
                try:
                    # Import protobuf
                    from pb import gfs_pb2, gfs_pb2_grpc
                    stub = gfs_pb2_grpc.GFSServiceStub(channel)
                    
                    # Try to get master list from peer
                    request = gfs_pb2.GetMasterListRequest()
                    response = stub.GetMasterList(request, timeout=2.0)
                    
                    if response.success and response.is_primary and response.primary_master:
                        logger.info(f"Found active primary master at {response.primary_master}")
                        return response.primary_master
                except Exception as e:
                    logger.debug(f"Could not contact {addr}: {e}")
                finally:
                    channel.close()
            except Exception as e:
                logger.debug(f"Failed to check {addr}: {e}")
        
        return None

    def _discover_all_peers(self) -> List[str]:
        """Discover all master peers on common ports"""
        discovered_peers = set()
        common_ports = [50060, 50061, 50062]
        
        for port in common_ports:
            if port == self.port:
                continue
            addr = f"{self.address}:{port}"
            try:
                channel = grpc.insecure_channel(addr)
                try:
                    # Import protobuf
                    from pb import gfs_pb2, gfs_pb2_grpc
                    stub = gfs_pb2_grpc.GFSServiceStub(channel)
                    
                    # Try to get master list from peer
                    request = gfs_pb2.GetMasterListRequest()
                    response = stub.GetMasterList(request, timeout=2.0)
                    
                    if response.success:
                        # Found an active master - add it as peer
                        discovered_peers.add(addr)
                        # Also add any masters it knows about
                        if response.primary_master and response.primary_master != f"{self.address}:{self.port}":
                            discovered_peers.add(response.primary_master)
                        for sec_master in response.secondary_masters:
                            if sec_master != f"{self.address}:{self.port}":
                                discovered_peers.add(sec_master)
                except Exception as e:
                    logger.debug(f"Could not contact {addr} for peer discovery: {e}")
                finally:
                    channel.close()
            except Exception as e:
                logger.debug(f"Failed to check {addr} for peer discovery: {e}")
        
        return list(discovered_peers)

    def _learn_current_term_from_peers(self):
        """Learn the current Raft term from existing peers and wait for heartbeats"""
        if not self.peers or not self.raft:
            return
        
        # Reset heartbeat timer to give leader time to send heartbeats
        # This prevents immediate elections when a new server joins
        with self.raft.lock:
            self.raft.last_heartbeat = time.time()
            logger.info(f"Secondary server - reset heartbeat timer, waiting for leader heartbeats before starting elections")

    def start(self):
        """Start the master server"""
        with self.lock:
            if self.running:
                raise RuntimeError("Server already running")
            self.running = True

        # Check for active primary master
        # Priority: 1) Check primary_addr if provided, 2) Check peers if provided, 3) Check common ports
        active_primary = None
        addresses_to_check = []
        
        # If primary_addr is provided, check that first
        if self.primary_addr:
            addresses_to_check.append(self.primary_addr)
            active_primary = self._check_for_active_primary([self.primary_addr])
        
        # If no active primary found and we have peers, check them
        if not active_primary and self.peers:
            active_primary = self._check_for_active_primary()
        
        # If still no active primary and no peers/primary_addr, check common ports
        if not active_primary and not self.peers and not self.primary_addr:
            # Check common master ports (50060, 50061, 50062)
            common_ports = [50060, 50061, 50062]
            common_addresses = [f"{self.address}:{p}" for p in common_ports if p != self.port]
            if common_addresses:
                active_primary = self._check_for_active_primary(common_addresses)
        
        # Discover peers if not already configured
        if not self.peers:
            discovered_peers = self._discover_all_peers()
            if discovered_peers:
                self.peers = discovered_peers
                logger.info(f"Discovered {len(discovered_peers)} peer(s): {', '.join(discovered_peers)}")
        
        # Determine role based on findings
        if active_primary:
            # Found an active primary - this server should be secondary
            if self.is_primary:
                logger.info(f"Active primary found at {active_primary}. Forcing this server to be secondary.")
                self.is_primary = False
            self.primary_addr = active_primary
        elif self.is_primary:
            # No active primary found, and we're marked as primary - that's fine
            logger.info("No active primary found. This server will become primary.")
            self.primary_addr = f"{self.address}:{self.port}"
        elif not self.peers and not self.primary_addr:
            # No peers and no primary_addr - this is likely the first server
            logger.info("No peers or primary address specified. This appears to be the first server - automatically becoming primary.")
            self.is_primary = True
            self.primary_addr = f"{self.address}:{self.port}"
        else:
            # We have peers or primary_addr but no active primary found - become secondary
            if not self.primary_addr:
                # If primary_addr wasn't set, we need to wait for Raft to determine leader
                logger.info("No active primary found. Starting as secondary. Raft will determine leader.")
            else:
                logger.info(f"Starting as secondary with primary address: {self.primary_addr}")

        # Initialize Raft with gRPC stub factory and persistence directory
        # Now self.peers should be populated (either from config or discovery)
        # Raft will use gRPC to communicate with peers and persist state to disk
        import os
        persist_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "raft")
        
        def apply_raft_log(command):
            if self.multi_master:
                self.multi_master.apply_metadata_update(command)
        
        def on_leader_change(is_leader: bool):
            """Callback when Raft leader state changes"""
            with self.lock:
                if is_leader:
                    # We became the leader - set is_primary to True
                    if not self.is_primary:
                        logger.info(f"[LEADER CHANGE] Node {self.server_id} became Raft leader - setting is_primary=True")
                        self.is_primary = True
                        self.primary_addr = f"{self.address}:{self.port}"
                else:
                    # We stepped down from leader - set is_primary to False
                    if self.is_primary:
                        logger.info(f"[LEADER CHANGE] Node {self.server_id} stepped down from Raft leader - setting is_primary=False")
                        self.is_primary = False
                        # Clear primary_addr since we're no longer primary
                        if self.primary_addr == f"{self.address}:{self.port}":
                            self.primary_addr = ""
                
        self.raft = RaftNode(self.server_id, self.peers, grpc_stub_factory=None, 
                           persist_dir=persist_dir, apply_callback=apply_raft_log,
                           leader_change_callback=on_leader_change, initial_term=self.current_term)
        
        # If this server is NOT primary and has peers, learn the current term from them first
        # This prevents new servers from starting elections immediately
        if not self.is_primary and self.peers:
            logger.info(f"Secondary server - learning current term from peers before starting Raft")
            self._learn_current_term_from_peers()
        
        self.raft.start()
        
        # If this server is primary and has no peers, it should be the Raft leader immediately
        # (since it's the only node in the cluster)
        # Start with a higher term to ensure it maintains leadership when peers join
        if self.is_primary and not self.peers:
            logger.info("Primary server with no peers - becoming Raft leader immediately")
            from master.internal.raft.raft import NodeState
            with self.raft.lock:
                self.raft.state = NodeState.LEADER
                self.raft.current_term = 100  # Start with high term to maintain leadership
                self.raft._save_persistent_state()
        
        # Initialize enhanced components
        self.fault_tolerance = FaultToleranceManager(self.metadata, self)
        self.fault_tolerance.start()
        
        # Initialize multi-master if we have peers (either configured or discovered)
        if self.peers:
            self.multi_master = MultiMasterManager(self, self.metadata, self.raft)
            self.multi_master.start()
            
            # Ensure primary_addr is set (either from check above or set it now)
            if self.is_primary and not self.primary_addr:
                self.primary_addr = f"{self.address}:{self.port}"
                
            self.load_balancer = LoadBalancer(self.primary_addr, self.peers)

        # Start background tasks in separate threads
        def run_background():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(self.run_background_tasks())
            except Exception as e:
                logger.error(f"Background task error: {e}")

        def run_cleanup():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(self.cleanup_expired_leases())
            except Exception as e:
                logger.error(f"Cleanup task error: {e}")

        threading.Thread(target=run_background, daemon=True).start()
        threading.Thread(target=run_cleanup, daemon=True).start()

        # Start gRPC server
        self.grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        
        # Register services
        try:
            # Add master directory and pb directory to path for imports
            import sys
            import os
            master_dir = os.path.dirname(os.path.abspath(__file__))
            pb_dir = os.path.join(master_dir, 'pb')
            
            if master_dir not in sys.path:
                sys.path.insert(0, master_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            
            # Import gfs_pb2 and make it available as top-level module
            from pb import gfs_pb2
            sys.modules['gfs_pb2'] = gfs_pb2
            
            # Now import gfs_pb2_grpc
            from pb import gfs_pb2_grpc
            
            # Import service implementation
            parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            if parent_dir not in sys.path:
                sys.path.insert(0, parent_dir)
            from master.internal.service.gfs_service import GFSServiceImpl
            gfs_pb2_grpc.add_GFSServiceServicer_to_server(GFSServiceImpl(self), self.grpc_server)
            logger.info("Registered GFSService")
        except ImportError as e:
            logger.warning(f"Protobuf code not generated yet. Run 'make proto' first. Error: {e}")
        except Exception as e:
            logger.error(f"Failed to register services: {e}")

        listen_addr = f"{self.address}:{self.port}"
        self.grpc_server.add_insecure_port(listen_addr)

        logger.info(f"Master server {self.server_id} starting on {listen_addr} (Primary: {self.is_primary})")
        self.grpc_server.start()

        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop()

    def stop(self):
        """Stop the master server"""
        with self.lock:
            if not self.running:
                return
            self.running = False

        if self.grpc_server:
            self.grpc_server.stop(grace=5)


def generate_server_id() -> str:
    """Generate a unique server ID"""
    return str(uuid.uuid4())[:8]


if __name__ == "__main__":
    import argparse

    logging.basicConfig(level=logging.INFO)

    parser = argparse.ArgumentParser(description="GFS Master Server")
    parser.add_argument("--port", type=int, default=50060, help="Port to listen on")
    parser.add_argument("--master-id", type=str, default="", help="Master server ID")
    parser.add_argument("--is-primary", action="store_true", help="Start as primary master")
    parser.add_argument("--primary-addr", type=str, default="", help="Address of primary master")
    parser.add_argument("--peers", type=str, default="", help="Comma-separated list of peer addresses")
    parser.add_argument("--address", type=str, default="localhost", help="Address to bind to")

    args = parser.parse_args()

    # Generate server ID if not provided
    server_id = args.master_id or generate_server_id()
    logger.info(f"Generated server ID: {server_id}")

    # Parse peers
    peer_list = [p.strip() for p in args.peers.split(",")] if args.peers else []

    # Create master server
    master_server = MasterServer(
        server_id=server_id,
        address=args.address,
        port=args.port,
        is_primary=args.is_primary,
        primary_addr=args.primary_addr,
        peers=peer_list
    )

    try:
        master_server.start()
    except KeyboardInterrupt:
        logger.info("Shutting down master server...")
        master_server.stop()


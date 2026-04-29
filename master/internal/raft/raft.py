"""
Raft consensus algorithm for leader election
"""

from typing import List, Optional, Dict, Any, Callable
import threading
import time
import logging
import os
import json
import pickle
from enum import IntEnum

import grpc

logger = logging.getLogger(__name__)


class NodeState(IntEnum):
    """Raft node state"""
    FOLLOWER = 0
    CANDIDATE = 1
    LEADER = 2


class LogEntry:
    """Represents a log entry"""
    def __init__(self, term: int, index: int, command: Any):
        self.term = term
        self.index = index
        self.command = command


class RaftNode:
    """Implements a simplified Raft consensus algorithm"""
    def __init__(self, node_id: str, peers: List[str], grpc_stub_factory: Optional[Callable] = None,
                 persist_dir: Optional[str] = None, apply_callback: Optional[Callable] = None,
                 leader_change_callback: Optional[Callable] = None, initial_term: int = 0):
        self.node_id = node_id
        self.peers = peers
        self.grpc_stub_factory = grpc_stub_factory
        self.persist_dir = persist_dir or os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "data", "raft")
        self.apply_callback = apply_callback
        self.leader_change_callback = leader_change_callback  # Callback when leader state changes
        
        # Ensure persist directory exists
        os.makedirs(self.persist_dir, exist_ok=True)
        
        # Persistent state file paths
        self.state_file = os.path.join(self.persist_dir, f"raft_state_{node_id}.json")
        self.log_file = os.path.join(self.persist_dir, f"raft_log_{node_id}.pkl")

        # Load persistent state from disk
        self._load_persistent_state()

        # Volatile state
        self.state = NodeState.FOLLOWER
        self.commit_index = -1
        self.last_applied = -1

        # Leader state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}

        # Election state - IMPROVED: Better randomization to avoid split votes
        # Increased timeout to prevent constant elections (1-2 seconds)
        import random
        base_timeout = 1.0  # 1 second base timeout
        random_offset = random.uniform(0, 1.0)  # 0-1 second random offset
        self.election_timeout = base_timeout + random_offset
        self.last_heartbeat = time.time()
        self.start_time = time.time()  # Track when Raft node was created

        # Channels (simulated with callbacks)
        self.vote_callbacks = []
        self.heartbeat_callbacks = []

        self.lock = threading.RLock()
        
        # Import protobuf modules
        try:
            import sys
            master_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            pb_dir = os.path.join(master_dir, 'pb')
            if master_dir not in sys.path:
                sys.path.insert(0, master_dir)
            if pb_dir not in sys.path:
                sys.path.insert(0, pb_dir)
            from pb import gfs_pb2, gfs_pb2_grpc
            sys.modules['gfs_pb2'] = gfs_pb2
            self.gfs_pb2 = gfs_pb2
            self.gfs_pb2_grpc = gfs_pb2_grpc
        except ImportError:
            self.gfs_pb2 = None
            self.gfs_pb2_grpc = None
            logger.warning("Protobuf modules not available for Raft")
    
    def _load_persistent_state(self):
        """Load persistent state from disk"""
        # Load state (term, voted_for)
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, 'r') as f:
                    state = json.load(f)
                    self.current_term = state.get('current_term', 0)
                    self.voted_for = state.get('voted_for', None)
                logger.info(f"Loaded Raft state: term={self.current_term}, voted_for={self.voted_for}")
            except Exception as e:
                logger.error(f"Failed to load Raft state: {e}")
                self.current_term = 0
                self.voted_for = None
        else:
            self.current_term = 0
            self.voted_for = None
        
        # Load log
        if os.path.exists(self.log_file):
            try:
                with open(self.log_file, 'rb') as f:
                    self.log = pickle.load(f)
                logger.info(f"Loaded Raft log: {len(self.log)} entries")
            except Exception as e:
                logger.error(f"Failed to load Raft log: {e}")
                self.log = []
        else:
            self.log = []
    
    def _save_persistent_state(self):
        """Save persistent state to disk"""
        try:
            # Save state
            state = {
                'current_term': self.current_term,
                'voted_for': self.voted_for
            }
            with open(self.state_file, 'w') as f:
                json.dump(state, f)
            
            # Save log
            with open(self.log_file, 'wb') as f:
                pickle.dump(self.log, f)
        except Exception as e:
            logger.error(f"Failed to save Raft persistent state: {e}")

    def start(self, ctx=None):
        """Begin the Raft node"""
        # Start background threads
        threading.Thread(target=self._run_election_timer, daemon=True).start()
        threading.Thread(target=self._run_heartbeat, daemon=True).start()
        threading.Thread(target=self._apply_worker, daemon=True).start()

    def _apply_worker(self):
        """Apply committed entries to state machine"""
        while True:
            time.sleep(0.01)
            
            # Check if we have entries to apply
            entries_to_apply = []
            with self.lock:
                if self.commit_index > self.last_applied:
                    # Get batch of entries
                    start_idx = self.last_applied + 1
                    end_idx = self.commit_index + 1
                    
                    # Ensure indices are valid for log
                    if start_idx < len(self.log):
                        entries_to_apply = self.log[start_idx:end_idx]
                        self.last_applied = self.commit_index
            
            # Apply entries outside lock to avoid blocking
            for entry in entries_to_apply:
                if self.apply_callback:
                    try:
                        self.apply_callback(entry.command)
                    except Exception as e:
                        logger.error(f"Failed to apply log entry {entry.index}: {e}")

    def request_vote(self, term: int, candidate_id: str, 
                    last_log_index: int, last_log_term: int) -> tuple[int, bool]:
        """Handle vote requests"""
        with self.lock:
            # Reject if term is less than current term
            if term < self.current_term:
                logger.debug(f"Node {self.node_id} rejecting vote request from {candidate_id}: term {term} < current term {self.current_term}")
                return self.current_term, False
            
            # If term is greater, become follower
            if term > self.current_term:
                logger.info(f"Node {self.node_id} received higher term {term} from {candidate_id}, stepping down from term {self.current_term}")
                self.current_term = term
                self.voted_for = None
                self.state = NodeState.FOLLOWER
                self._save_persistent_state()  # Persist state change

            # Vote if we haven't voted and candidate's log is at least as up-to-date
            if self.voted_for is None or self.voted_for == candidate_id:
                last_log_term_local = self._get_last_log_term()
                last_log_index_local = self._get_last_log_index()
                
                if (last_log_term > last_log_term_local or 
                    (last_log_term == last_log_term_local and last_log_index >= last_log_index_local)):
                    self.voted_for = candidate_id
                    self.last_heartbeat = time.time()
                    self._save_persistent_state()  # Persist vote
                    logger.debug(f"Node {self.node_id} voting for {candidate_id} in term {term}")
                    return self.current_term, True
                else:
                    logger.debug(f"Node {self.node_id} rejecting vote: candidate's log not up-to-date")

            return self.current_term, False

    def append_entries(self, term: int, leader_id: str, prev_log_index: int,
                      prev_log_term: int, entries: List[LogEntry], 
                      leader_commit: int) -> tuple[int, bool]:
        """Handle append entries requests (heartbeat)"""
        with self.lock:
            # If term is greater, become follower
            if term > self.current_term:
                was_leader = self.state == NodeState.LEADER
                self.current_term = term
                self.state = NodeState.FOLLOWER
                self.voted_for = None
                self._save_persistent_state()  # Persist state change
                # Notify master server that we stepped down from leader
                if self.leader_change_callback and was_leader:
                    try:
                        self.leader_change_callback(False)  # False = stepped down
                    except Exception as e:
                        logger.error(f"Error in leader_change_callback: {e}")

            # Reject if term is less
            if term < self.current_term:
                return self.current_term, False

            # Reset election timeout
            self.last_heartbeat = time.time()
            self.state = NodeState.FOLLOWER

            # Notify heartbeat callbacks
            for callback in self.heartbeat_callbacks:
                try:
                    callback()
                except:
                    pass

            # Check if log matches
            if prev_log_index >= 0:
                if prev_log_index >= len(self.log):
                    return self.current_term, False
                if self.log[prev_log_index].term != prev_log_term:
                    return self.current_term, False

            # Append new entries
            if entries:
                # Remove conflicting entries
                insert_index = prev_log_index + 1
                if insert_index < len(self.log):
                    self.log = self.log[:insert_index]
                self.log.extend(entries)
                self._save_persistent_state()  # Persist log changes

            # Update commit index
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)

            return self.current_term, True

    def is_leader(self) -> bool:
        """Check if this node is the leader"""
        with self.lock:
            return self.state == NodeState.LEADER

    def get_current_term(self) -> int:
        """Get the current term"""
        with self.lock:
            return self.current_term

    def get_state(self) -> NodeState:
        """Get the current state"""
        with self.lock:
            return self.state

    def append_log(self, command: Any) -> int:
        """Append a log entry (leader only)"""
        with self.lock:
            if self.state != NodeState.LEADER:
                return -1

            entry = LogEntry(
                term=self.current_term,
                index=len(self.log),
                command=command
            )
            self.log.append(entry)
            self._save_persistent_state()  # Persist log entry
            return entry.index

    def _get_last_log_index(self) -> int:
        """Get the last log index"""
        if not self.log:
            return -1
        return self.log[-1].index

    def _get_last_log_term(self) -> int:
        """Get the last log term"""
        if not self.log:
            return -1
        return self.log[-1].term

    def _run_election_timer(self):
        """Run election timer"""
        last_timeout_log = 0.0  # Track when we last logged timeout to avoid spam
        while True:
            time.sleep(0.05)  # Check every 50ms

            with self.lock:
                state = self.state
                timeout = self.election_timeout
                last_heartbeat = self.last_heartbeat

            if state == NodeState.LEADER:
                continue

            elapsed = time.time() - last_heartbeat
            if elapsed >= timeout:
                # Log timeout only once per second to avoid spam
                current_time = time.time()
                if current_time - last_timeout_log >= 1.0:
                    logger.info(f"[ELECTION TIMEOUT] Node {self.node_id} no heartbeat for {elapsed:.3f}s (timeout: {timeout:.3f}s)")
                    last_timeout_log = current_time
                self._start_election()

    def _start_election(self):
        """Start an election"""
        with self.lock:
            # Don't start election if we just started (give leader time to send heartbeats)
            time_since_start = time.time() - self.start_time
            if time_since_start < 2.0:  # Wait at least 2 seconds after start to allow leader heartbeats
                # Only log once to avoid spam
                if not hasattr(self, '_election_skip_logged') or not self._election_skip_logged:
                    logger.debug(f"Node {self.node_id} skipping election - just started ({time_since_start:.3f}s ago), waiting for leader heartbeats")
                    self._election_skip_logged = True
                return
            # Reset the flag once we're past the initial wait period
            if hasattr(self, '_election_skip_logged'):
                self._election_skip_logged = False
            
            self.state = NodeState.CANDIDATE
            self.current_term += 1
            self.voted_for = self.node_id
            self._save_persistent_state()  # Persist term increment
            term = self.current_term
            last_log_index = self._get_last_log_index()
            last_log_term = self._get_last_log_term()
            peers_list = list(self.peers)  # Copy to avoid holding lock

        logger.info(f"[ELECTION] Node {self.node_id} starting election for term {term} (peers: {peers_list})")
        votes = 1  # Vote for self
        vote_results = []

        # Request votes from peers (in real implementation, make RPC calls)
        for peer in peers_list:
            # Simulate vote request
            vote = self._request_vote_from_peer(peer, term, last_log_index, last_log_term)
            vote_results.append(vote)

        # Count votes
        votes += sum(1 for v in vote_results if v)

        # Check if we won
        needed = (len(peers_list) + 1) // 2 + 1
        logger.info(f"[ELECTION] Node {self.node_id} election results: {votes}/{needed} votes (total nodes: {len(peers_list) + 1})")
        if votes >= needed:
            with self.lock:
                if self.state == NodeState.CANDIDATE and self.current_term == term:
                    was_leader = self.state == NodeState.LEADER
                    self.state = NodeState.LEADER
                    # Initialize nextIndex and matchIndex
                    for peer in peers_list:
                        self.next_index[peer] = len(self.log)
                        self.match_index[peer] = -1
                    self._save_persistent_state()  # Persist leader state
                    logger.info(f"[LEADER ELECTED] Node {self.node_id} won election and became LEADER for term {term}")
                    # Notify master server that we became leader
                    if self.leader_change_callback and not was_leader:
                        try:
                            self.leader_change_callback(True)  # True = became leader
                        except Exception as e:
                            logger.error(f"Error in leader_change_callback: {e}")
                else:
                    logger.warning(f"[ELECTION] Node {self.node_id} won election but state changed (state={self.state}, term={self.current_term})")
        else:
            logger.info(f"[ELECTION] Node {self.node_id} lost election with {votes} votes (needed {needed})")

    def _request_vote_from_peer(self, peer_addr: str, term: int, 
                               last_log_index: int, last_log_term: int) -> bool:
        """Request vote from a peer via gRPC"""
        if not self.gfs_pb2 or not self.gfs_pb2_grpc:
            logger.warning("Protobuf not available, cannot request vote")
            return False
        
        try:
            # Parse peer address (format: "host:port" or just "host")
            if ':' in peer_addr:
                host, port = peer_addr.split(':')
            else:
                host = peer_addr
                port = 50060  # Default master port
            
            # Create gRPC channel
            channel = grpc.insecure_channel(f"{host}:{port}")
            try:
                stub = self.gfs_pb2_grpc.GFSServiceStub(channel)
                
                # Create request
                request = self.gfs_pb2.RequestVoteRequest(
                    term=term,
                    candidate_id=self.node_id,
                    last_log_index=last_log_index,
                    last_log_term=last_log_term
                )
                
                # Make RPC call with timeout
                response = stub.RequestVote(request, timeout=2.0)
                
                # Update term if peer has higher term
                if response.term > term:
                    with self.lock:
                        if response.term > self.current_term:
                            was_leader = self.state == NodeState.LEADER
                            self.current_term = response.term
                            self.state = NodeState.FOLLOWER
                            self.voted_for = None
                            # Notify master server that we stepped down from leader
                            if self.leader_change_callback and was_leader:
                                try:
                                    self.leader_change_callback(False)  # False = stepped down
                                except Exception as e:
                                    logger.error(f"Error in leader_change_callback: {e}")
                
                return response.vote_granted
                
            finally:
                channel.close()
                
        except Exception as e:
            logger.warning(f"Failed to request vote from {peer_addr}: {e}")
            return False

    def _run_heartbeat(self):
        """Run heartbeat sender"""
        while True:
            time.sleep(0.1)  # Send every 100ms (reduced frequency to avoid overload)

            with self.lock:
                state = self.state
                term = self.current_term

            if state == NodeState.LEADER:
                # Send heartbeats to all peers
                if self.peers:
                    for peer in self.peers:
                        self._send_heartbeat_to_peer(peer, term)
                # Leader doesn't need to reset its own heartbeat timer
                # It only steps down if it receives a higher term

    def _send_heartbeat_to_peer(self, peer_addr: str, term: int):
        """Send heartbeat to a peer via gRPC AppendEntries"""
        if not self.gfs_pb2 or not self.gfs_pb2_grpc:
            return
        
        try:
            # Parse peer address
            if ':' in peer_addr:
                host, port = peer_addr.split(':')
            else:
                host = peer_addr
                port = 50060
            
            # Create gRPC channel
            channel = grpc.insecure_channel(f"{host}:{port}")
            try:
                stub = self.gfs_pb2_grpc.GFSServiceStub(channel)
                
                # Get log entries to send
                with self.lock:
                    peer_next_index = self.next_index.get(peer_addr, len(self.log))
                    prev_log_index = peer_next_index - 1
                    prev_log_term = -1
                    if prev_log_index >= 0 and prev_log_index < len(self.log):
                        prev_log_term = self.log[prev_log_index].term
                    
                    # Get entries to send
                    entries = []
                    if peer_next_index < len(self.log):
                        entries = [self.log[i] for i in range(peer_next_index, len(self.log))]
                    
                    leader_commit = self.commit_index
                
                # Convert log entries to protobuf format
                pb_entries = []
                for entry in entries:
                    # Convert LogEntry to MetadataUpdate
                    if hasattr(entry.command, '__dict__'):
                        # If command is already a MetadataUpdate-like object
                        update = self.gfs_pb2.MetadataUpdate(
                            type=getattr(entry.command, 'type', 0),
                            file_path=getattr(entry.command, 'file_path', ''),
                            timestamp=getattr(entry.command, 'timestamp', int(time.time()))
                        )
                        pb_entries.append(update)
                
                # Create request
                request = self.gfs_pb2.AppendEntriesRequest(
                    term=term,
                    leader_id=self.node_id,
                    prev_log_index=prev_log_index,
                    prev_log_term=prev_log_term,
                    entries=pb_entries,
                    leader_commit=leader_commit
                )
                
                # Make RPC call with timeout
                response = stub.AppendEntries(request, timeout=1.0)
                
                # Update term if peer has higher term
                # Only step down if we receive a significantly higher term (to prevent flapping)
                if response.term > term:
                    with self.lock:
                        if response.term > self.current_term:
                            was_leader = self.state == NodeState.LEADER
                            logger.info(f"Leader {self.node_id} stepping down: received term {response.term} > current term {self.current_term}")
                            self.current_term = response.term
                            self.state = NodeState.FOLLOWER
                            self.voted_for = None
                            self.last_heartbeat = time.time()  # Reset heartbeat timer
                            self._save_persistent_state()
                            # Notify master server that we stepped down from leader
                            if self.leader_change_callback and was_leader:
                                try:
                                    self.leader_change_callback(False)  # False = stepped down
                                except Exception as e:
                                    logger.error(f"Error in leader_change_callback: {e}")
                
                # Update next_index and match_index based on response
                if response.success:
                    with self.lock:
                        if peer_addr in self.next_index:
                            self.next_index[peer_addr] = len(self.log)
                            self.match_index[peer_addr] = len(self.log) - 1
                else:
                    # Decrement next_index and retry
                    with self.lock:
                        if peer_addr in self.next_index and self.next_index[peer_addr] > 0:
                            self.next_index[peer_addr] -= 1
                
            finally:
                channel.close()
                
        except Exception as e:
            logger.debug(f"Failed to send heartbeat to {peer_addr}: {e}")
            # Don't log as error - network issues are common


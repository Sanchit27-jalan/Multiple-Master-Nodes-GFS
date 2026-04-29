"""
Optional Enhancements: ACLs, Snapshots, Storage Quotas
"""

import logging
import time
from typing import Dict, Optional, List
from dataclasses import dataclass

logger = logging.getLogger(__name__)


# ==================== Access Control Lists (ACLs) ====================

@dataclass
class ACL:
    """Access Control List entry"""
    user: str
    permissions: int  # Read(4), Write(2), Execute(1)
    group: Optional[str] = None


class ACLManager:
    """Manages Access Control Lists for files and directories"""
    
    def __init__(self):
        self.acls: Dict[str, List[ACL]] = {}  # file_path -> [ACL]
        self.lock = __import__('threading').RLock()
    
    def set_acl(self, file_path: str, acls: List[ACL]):
        """Set ACL for a file"""
        with self.lock:
            self.acls[file_path] = acls
            logger.info(f"Set ACL for {file_path}: {len(acls)} entries")
    
    def get_acl(self, file_path: str) -> List[ACL]:
        """Get ACL for a file"""
        with self.lock:
            return self.acls.get(file_path, [])
    
    def check_permission(self, file_path: str, user: str, permission: int) -> bool:
        """Check if user has permission"""
        with self.lock:
            acls = self.acls.get(file_path, [])
            
            # Check user-specific ACL
            for acl in acls:
                if acl.user == user:
                    return (acl.permissions & permission) == permission
            
            # Check group ACL
            for acl in acls:
                if acl.group and acl.user == user:  # Simplified: would check user groups
                    return (acl.permissions & permission) == permission
            
            # Default: no access
            return False
    
    def delete_acl(self, file_path: str):
        """Delete ACL for a file"""
        with self.lock:
            if file_path in self.acls:
                del self.acls[file_path]


# ==================== Snapshots (Copy-on-Write) ====================

@dataclass
class Snapshot:
    """Filesystem snapshot"""
    snapshot_id: str
    timestamp: int
    root_path: str
    chunk_mappings: Dict[int, int]  # old_chunk_handle -> new_chunk_handle


class SnapshotManager:
    """Manages filesystem snapshots using copy-on-write"""
    
    def __init__(self, metadata_store, namespace):
        self.metadata = metadata_store
        self.namespace = namespace
        self.snapshots: Dict[str, Snapshot] = {}
        self.lock = __import__('threading').RLock()
    
    def create_snapshot(self, snapshot_path: str, source_path: str) -> str:
        """Create a snapshot of a path"""
        snapshot_id = f"snapshot_{int(time.time())}"
        
        with self.lock:
            # Create snapshot metadata
            snapshot = Snapshot(
                snapshot_id=snapshot_id,
                timestamp=int(time.time()),
                root_path=source_path,
                chunk_mappings={}
            )
            
            # Copy namespace structure (copy-on-write)
            # Chunks will be copied only when modified
            self.snapshots[snapshot_id] = snapshot
            
            logger.info(f"Created snapshot {snapshot_id} of {source_path}")
            return snapshot_id
    
    def get_snapshot(self, snapshot_id: str) -> Optional[Snapshot]:
        """Get snapshot by ID"""
        with self.lock:
            return self.snapshots.get(snapshot_id)
    
    def delete_snapshot(self, snapshot_id: str):
        """Delete a snapshot"""
        with self.lock:
            if snapshot_id in self.snapshots:
                # Clean up snapshot chunks (if not referenced elsewhere)
                del self.snapshots[snapshot_id]
                logger.info(f"Deleted snapshot {snapshot_id}")
    
    def copy_chunk_on_write(self, chunk_handle: int, snapshot_id: str) -> int:
        """Copy chunk on write for snapshot"""
        snapshot = self.get_snapshot(snapshot_id)
        if not snapshot:
            return chunk_handle
        
        # Check if already copied
        if chunk_handle in snapshot.chunk_mappings:
            return snapshot.chunk_mappings[chunk_handle]
        
        # Create new chunk handle for snapshot
        # In real implementation, would copy chunk data
        new_handle = chunk_handle + 1000000  # Simple mapping
        snapshot.chunk_mappings[chunk_handle] = new_handle
        
        logger.debug(f"Copied chunk {chunk_handle} -> {new_handle} for snapshot {snapshot_id}")
        return new_handle


# ==================== Storage Quotas ====================

@dataclass
class Quota:
    """Storage quota"""
    user: str
    soft_limit: int  # bytes
    hard_limit: int  # bytes
    current_usage: int = 0


class QuotaManager:
    """Manages storage quotas for users"""
    
    def __init__(self):
        self.quotas: Dict[str, Quota] = {}  # user -> Quota
        self.lock = __import__('threading').RLock()
    
    def set_quota(self, user: str, soft_limit: int, hard_limit: int):
        """Set quota for a user"""
        with self.lock:
            if user in self.quotas:
                quota = self.quotas[user]
                quota.soft_limit = soft_limit
                quota.hard_limit = hard_limit
            else:
                self.quotas[user] = Quota(
                    user=user,
                    soft_limit=soft_limit,
                    hard_limit=hard_limit,
                    current_usage=0
                )
            logger.info(f"Set quota for {user}: soft={soft_limit}, hard={hard_limit}")
    
    def get_quota(self, user: str) -> Optional[Quota]:
        """Get quota for a user"""
        with self.lock:
            return self.quotas.get(user)
    
    def check_quota(self, user: str, additional_bytes: int) -> tuple[bool, str]:
        """Check if user can use additional bytes"""
        with self.lock:
            quota = self.quotas.get(user)
            if not quota:
                return True, ""  # No quota set
            
            new_usage = quota.current_usage + additional_bytes
            
            if new_usage > quota.hard_limit:
                return False, f"Hard quota limit exceeded: {new_usage} > {quota.hard_limit}"
            
            if new_usage > quota.soft_limit:
                return True, f"Soft quota limit exceeded: {new_usage} > {quota.soft_limit}"
            
            return True, ""
    
    def update_usage(self, user: str, bytes_delta: int):
        """Update usage for a user"""
        with self.lock:
            if user in self.quotas:
                self.quotas[user].current_usage += bytes_delta
                logger.debug(f"Updated usage for {user}: {self.quotas[user].current_usage}")
    
    def get_usage(self, user: str) -> int:
        """Get current usage for a user"""
        with self.lock:
            quota = self.quotas.get(user)
            return quota.current_usage if quota else 0
    
    def delete_quota(self, user: str):
        """Delete quota for a user"""
        with self.lock:
            if user in self.quotas:
                del self.quotas[user]


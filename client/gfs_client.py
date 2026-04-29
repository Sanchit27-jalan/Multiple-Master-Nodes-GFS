"""
GFS Client Library

This module provides a Python client for interacting with the GFS (Google File System) implementation.
Enhanced with multi-master load balancing support.
"""

import grpc
from typing import Optional, List, Tuple
import logging
import random
import time

# Import protobuf modules
import sys
import os

# Add pb directory to path
client_dir = os.path.dirname(os.path.abspath(__file__))
pb_dir = os.path.join(client_dir, 'pb')
if client_dir not in sys.path:
    sys.path.insert(0, client_dir)
if pb_dir not in sys.path:
    sys.path.insert(0, pb_dir)

from pb import gfs_pb2, gfs_pb2_grpc

logger = logging.getLogger(__name__)


class GFSClient:
    """Client for interacting with GFS master server with multi-master load balancing"""

    def __init__(self, master_address: str = "localhost:50060", enable_load_balancing: bool = True):
        """
        Initialize GFS client with multi-master support

        Args:
            master_address: Address of the master server (host:port) - can be any master
            enable_load_balancing: If True, use secondary masters for read operations
        """
        self.initial_master_address = master_address
        self.enable_load_balancing = enable_load_balancing
        
        # Master information
        self.primary_master: Optional[str] = None
        self.secondary_masters: List[str] = []
        self.all_masters: List[str] = []
        
        # Connection pools for each master
        self.channels: dict[str, grpc.Channel] = {}
        self.stubs: dict[str, gfs_pb2_grpc.GFSServiceStub] = {}
        
        # Load balancing state
        self.master_loads: dict[str, float] = {}  # master_addr -> load (requests/sec)
        self.request_counts: dict[str, int] = {}  # master_addr -> request count
        self.last_update: dict[str, float] = {}  # master_addr -> last update time
        self.current_read_master_index = 0  # For round-robin
        
        # Connect and discover masters
        self._connect()
        if self.enable_load_balancing:
            self._discover_masters()

    def _connect(self):
        """Establish connection to initial master server"""
        try:
            channel = grpc.insecure_channel(self.initial_master_address)
            stub = gfs_pb2_grpc.GFSServiceStub(channel)
            self.channels[self.initial_master_address] = channel
            self.stubs[self.initial_master_address] = stub
            logger.info(f"Connected to master at {self.initial_master_address}")
        except Exception as e:
            logger.error(f"Failed to connect to master: {e}")
            raise

    def _discover_masters(self):
        """Discover all master nodes from the initial master"""
        try:
            stub = self.stubs.get(self.initial_master_address)
            if not stub:
                logger.warning("Cannot discover masters: not connected")
                return
            
            request = gfs_pb2.GetMasterListRequest()
            response = stub.GetMasterList(request)
            
            if response.success:
                self.primary_master = response.primary_master
                self.secondary_masters = list(response.secondary_masters)
                self.all_masters = [self.primary_master] + self.secondary_masters
                
                # Create connections to all masters
                for master_addr in self.all_masters:
                    if master_addr not in self.channels:
                        try:
                            channel = grpc.insecure_channel(master_addr)
                            stub = gfs_pb2_grpc.GFSServiceStub(channel)
                            self.channels[master_addr] = channel
                            self.stubs[master_addr] = stub
                            logger.info(f"Connected to master at {master_addr}")
                        except Exception as e:
                            logger.warning(f"Failed to connect to master {master_addr}: {e}")
                
                logger.info(f"Discovered {len(self.all_masters)} masters: primary={self.primary_master}, secondaries={self.secondary_masters}")
            else:
                logger.warning(f"Failed to discover masters: {response.error_message}")
                # Fallback: use only initial master
                self.primary_master = self.initial_master_address
                self.all_masters = [self.primary_master]
        except Exception as e:
            logger.error(f"Error discovering masters: {e}")
            # Fallback: use only initial master
            self.primary_master = self.initial_master_address
            self.all_masters = [self.primary_master]

    def _get_primary_stub(self) -> Optional[gfs_pb2_grpc.GFSServiceStub]:
        """Get stub for primary master (for write operations) - refreshes master list if needed"""
        # Periodically refresh master list to discover current leader (every 5 seconds - more frequent)
        now = time.time()
        if not hasattr(self, '_last_master_refresh') or (now - self._last_master_refresh) > 5.0:
            try:
                self._discover_masters()  # Refresh to get current leader
                self._last_master_refresh = now
            except Exception as e:
                logger.debug(f"Failed to refresh master list: {e}")
        
        if not self.primary_master:
            # Fallback to initial master
            return self.stubs.get(self.initial_master_address)
        return self.stubs.get(self.primary_master)

    def _select_read_master(self) -> Optional[str]:
        """Select a master for read operations (load balancing)"""
        if not self.enable_load_balancing or not self.secondary_masters:
            # No load balancing: use primary
            return self.primary_master or self.initial_master_address
        
        # Get healthy secondary masters
        healthy = self._get_healthy_masters()
        
        if not healthy:
            # No healthy secondaries: fallback to primary
            return self.primary_master or self.initial_master_address
        
        # Round-robin selection
        selected = healthy[self.current_read_master_index % len(healthy)]
        self.current_read_master_index += 1
        
        # Update load tracking
        self._update_request_count(selected)
        
        return selected

    def _get_healthy_masters(self) -> List[str]:
        """Get list of healthy secondary masters"""
        healthy = []
        now = time.time()
        
        for master in self.secondary_masters:
            # Check if master is responsive (has recent updates)
            last_update = self.last_update.get(master, 0)
            if now - last_update < 30.0:  # Consider healthy if updated in last 30s
                healthy.append(master)
            else:
                # Try to verify connection
                if master in self.stubs:
                    healthy.append(master)  # Assume healthy if we have a connection
        
        return healthy

    def _update_request_count(self, master_addr: str):
        """Update request count for a master"""
        now = time.time()
        self.request_counts[master_addr] = self.request_counts.get(master_addr, 0) + 1
        
        # Calculate load (requests per second)
        if master_addr in self.last_update:
            time_diff = now - self.last_update[master_addr]
            if time_diff > 0:
                self.master_loads[master_addr] = self.request_counts[master_addr] / time_diff
        
        self.last_update[master_addr] = now

    def _get_read_stub(self) -> Optional[gfs_pb2_grpc.GFSServiceStub]:
        """Get stub for read operations (with load balancing)"""
        master_addr = self._select_read_master()
        if master_addr:
            return self.stubs.get(master_addr)
        # Fallback
        return self._get_primary_stub()

    def close(self):
        """Close all connections"""
        for channel in self.channels.values():
            if channel:
                channel.close()
        self.channels.clear()
        self.stubs.clear()

    def create_file(self, file_path: str, replication_factor: int = 3) -> bool:
        """
        Create a new file (always uses primary master)

        Args:
            file_path: Path to the file
            replication_factor: Number of replicas (default: 3)

        Returns:
            True if successful, False otherwise
        """
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return False
            
            request = gfs_pb2.CreateFileRequest(
                file_path=file_path,
                replication_factor=replication_factor
            )
            response = stub.CreateFile(request)
            if not response.success:
                logger.error(f"Create file failed: {response.error_message}")
            return response.success
        except Exception as e:
            logger.error(f"Failed to create file {file_path}: {e}")
            return False

    def read_file(self, file_path: str, offset: int = 0, length: int = -1) -> Optional[bytes]:
        """
        Read data from a file (uses load balancing if enabled)

        Args:
            file_path: Path to the file
            offset: Byte offset to start reading from
            length: Number of bytes to read (-1 for all remaining)

        Returns:
            File data as bytes, or None if error
        """
        # Try with load-balanced master first (if enabled)
        if self.enable_load_balancing and self.secondary_masters:
            logger.info(f"Reading file {file_path} with load balancing enabled on secondary masters")
            print(f"Reading file {file_path} with load balancing enabled on secondary masters")
            stub = self._get_read_stub()
            if stub:
                try:
                    request = gfs_pb2.ReadFileRequest(
                        file_path=file_path,
                        offset=offset,
                        length=length if length > 0 else 0
                    )
                    response = stub.ReadFile(request)
                    if response.success:
                        return response.data
                    # If "File not found", it might be a sync delay - retry with primary
                    if "not found" in response.error_message.lower():
                        logger.debug(f"File not found on secondary, retrying with primary: {response.error_message}")
                    else:
                        logger.error(f"Read failed: {response.error_message}")
                        return None
                except Exception as e:
                    logger.warning(f"Read from secondary failed: {e}, retrying with primary")
        
        # Fallback to primary master
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return None
            
            request = gfs_pb2.ReadFileRequest(
                file_path=file_path,
                offset=offset,
                length=length if length > 0 else 0
            )
            response = stub.ReadFile(request)
            if not response.success:
                logger.error(f"Read failed: {response.error_message}")
                return None
            return response.data
        except Exception as e:
            logger.error(f"Failed to read file {file_path}: {e}")
            return None

    def write_file(self, file_path: str, data: bytes, offset: int = 0) -> int:
        """
        Write data to a file (always uses primary master)

        Args:
            file_path: Path to the file
            data: Data to write
            offset: Byte offset to start writing at

        Returns:
            Number of bytes written, or -1 if error
        """
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return -1
            
            request = gfs_pb2.WriteFileRequest(
                file_path=file_path,
                data=data,
                offset=offset
            )
            response = stub.WriteFile(request)
            if not response.success:
                logger.error(f"Write failed: {response.error_message}")
                return -1
            return response.bytes_written
        except Exception as e:
            logger.error(f"Failed to write file {file_path}: {e}")
            return -1

    def record_append(self, file_path: str, data: bytes) -> int:
        """
        Atomically append a record to a file (always uses primary master)

        Args:
            file_path: Path to the file
            data: Data to append

        Returns:
            Offset where data was appended, or -1 if error
        """
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return -1
            
            request = gfs_pb2.RecordAppendRequest(
                file_path=file_path,
                data=data
            )
            response = stub.RecordAppend(request)
            if not response.success:
                logger.error(f"Record append failed: {response.error_message}")
                return -1
            return response.offset
        except Exception as e:
            logger.error(f"Failed to append to file {file_path}: {e}")
            return -1

    def delete_file(self, file_path: str) -> bool:
        """
        Delete a file (always uses primary master)

        Args:
            file_path: Path to the file

        Returns:
            True if successful, False otherwise
        """
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return False
            
            request = gfs_pb2.DeleteFileRequest(file_path=file_path)
            response = stub.DeleteFile(request)
            if not response.success:
                logger.error(f"Delete failed: {response.error_message}")
            return response.success
        except Exception as e:
            logger.error(f"Failed to delete file {file_path}: {e}")
            return False

    def list_files(self, directory_path: str = "/", recursive: bool = False) -> List[str]:
        """
        List files in a directory (uses load balancing if enabled)
        
        Note: List operations are more sensitive to metadata sync delays, so we
        try secondary first but always fallback to primary if result seems incomplete.

        Args:
            directory_path: Path to the directory
            recursive: Whether to list recursively

        Returns:
            List of file paths
        """
        # Try with load-balanced master first (if enabled)
        secondary_result = None
        if self.enable_load_balancing and self.secondary_masters:
            stub = self._get_read_stub()
            if stub:
                try:
                    request = gfs_pb2.ListFilesRequest(
                        directory_path=directory_path,
                        recursive=recursive
                    )
                    response = stub.ListFiles(request)
                    if response.success:
                        secondary_result = list(response.files)
                        # If we got results, use them (even if empty - might be correct)
                        # But if we're listing root and got empty, verify with primary
                        if directory_path == "/" and len(secondary_result) == 0:
                            logger.debug("Empty list from secondary for root, verifying with primary")
                        else:
                            return secondary_result
                    # If failed, fallback to primary
                    logger.debug(f"List files failed on secondary: {response.error_message}, retrying with primary")
                except Exception as e:
                    logger.warning(f"List files from secondary failed: {e}, retrying with primary")
        
        # Always verify with primary master (for consistency)
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return secondary_result if secondary_result is not None else []
            
            request = gfs_pb2.ListFilesRequest(
                directory_path=directory_path,
                recursive=recursive
            )
            response = stub.ListFiles(request)
            if not response.success:
                logger.error(f"List files failed: {response.error_message}")
                return secondary_result if secondary_result is not None else []
            
            primary_result = list(response.files)
            
            # If secondary returned different results, use primary (more authoritative)
            if secondary_result is not None and set(secondary_result) != set(primary_result):
                logger.debug(f"Secondary and primary returned different results, using primary: {primary_result}")
            
            return primary_result
        except Exception as e:
            logger.error(f"Failed to list files in {directory_path}: {e}")
            return secondary_result if secondary_result is not None else []

    def get_file_metadata(self, file_path: str) -> Optional[dict]:
        """
        Get metadata for a file (uses load balancing if enabled)

        Args:
            file_path: Path to the file

        Returns:
            Dictionary with file metadata, or None if error
        """
        # Try with load-balanced master first (if enabled)
        if self.enable_load_balancing and self.secondary_masters:
            stub = self._get_read_stub()
            if stub:
                try:
                    request = gfs_pb2.GetFileMetadataRequest(file_path=file_path)
                    response = stub.GetFileMetadata(request)
                    if response.success:
                        metadata = response.metadata
                        result = {
                            "path": metadata.file_path,
                            "size": metadata.size,
                            "created_time": metadata.created_time,
                            "modified_time": metadata.modified_time,
                            "chunks": [{"handle": c.handle, "version": c.version, "size": c.size}
                                      for c in metadata.chunks]
                        }
                        # Add permissions if available
                        if hasattr(metadata, 'permissions') and metadata.permissions:
                            result["permissions"] = {
                                "owner": metadata.permissions.owner,
                                "group": metadata.permissions.group,
                                "mode": metadata.permissions.mode
                            }
                        return result
                    # If "File not found", it might be a sync delay - retry with primary
                    if "not found" in response.error_message.lower():
                        logger.debug(f"File not found on secondary, retrying with primary: {response.error_message}")
                    else:
                        logger.error(f"Get metadata failed: {response.error_message}")
                        return None
                except Exception as e:
                    logger.warning(f"Get metadata from secondary failed: {e}, retrying with primary")
        
        # Fallback to primary master
        try:
            stub = self._get_primary_stub()
            if not stub:
                logger.error("Not connected to master server")
                return None
            
            request = gfs_pb2.GetFileMetadataRequest(file_path=file_path)
            response = stub.GetFileMetadata(request)
            if not response.success:
                logger.error(f"Get metadata failed: {response.error_message}")
                return None
            
            metadata = response.metadata
            result = {
                "path": metadata.file_path,
                "size": metadata.size,
                "created_time": metadata.created_time,
                "modified_time": metadata.modified_time,
                "chunks": [{"handle": c.handle, "version": c.version, "size": c.size}
                          for c in metadata.chunks]
            }
            
            # Add permissions if available
            if hasattr(metadata, 'permissions') and metadata.permissions:
                result["permissions"] = {
                    "owner": metadata.permissions.owner,
                    "group": metadata.permissions.group,
                    "mode": metadata.permissions.mode
                }
            
            return result
        except Exception as e:
            logger.error(f"Failed to get metadata for {file_path}: {e}")
            return None

    def get_chunk_locations(self, file_path: str, chunk_index: int = 0) -> Optional[List[dict]]:
        """
        Get chunk locations for a file (uses load balancing if enabled)

        Args:
            file_path: Path to the file
            chunk_index: Index of the chunk

        Returns:
            List of chunk locations, or None if error
        """
        try:
            stub = self._get_read_stub()
            if not stub:
                logger.error("Not connected to master server")
                return None
            
            request = gfs_pb2.GetChunkLocationsRequest(
                file_path=file_path,
                chunk_index=chunk_index
            )
            response = stub.GetChunkLocations(request)
            if not response.success:
                logger.error(f"Get chunk locations failed: {response.error_message}")
                return None
            
            locations = []
            for loc in response.locations:
                location_dict = {
                    "server_address": loc.server_address,
                    "port": loc.port
                }
                # Add chunk handle info if available
                if hasattr(loc, 'chunk_handle') and loc.chunk_handle:
                    location_dict["chunk_handle"] = {
                        "handle": loc.chunk_handle.handle,
                        "version": loc.chunk_handle.version,
                        "size": loc.chunk_handle.size
                    }
                locations.append(location_dict)
            
            return locations
        except Exception as e:
            logger.error(f"Failed to get chunk locations for {file_path}: {e}")
            return None

    def get_master_info(self) -> dict:
        """
        Get information about discovered masters

        Returns:
            Dictionary with master information
        """
        return {
            "primary_master": self.primary_master,
            "secondary_masters": self.secondary_masters,
            "all_masters": self.all_masters,
            "load_balancing_enabled": self.enable_load_balancing,
            "master_loads": self.master_loads.copy(),
            "request_counts": self.request_counts.copy()
        }

    def __enter__(self):
        """Context manager entry"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.close()


# Example usage
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    # Create client with load balancing enabled
    with GFSClient("localhost:50060", enable_load_balancing=True) as client:
        # Print master info
        info = client.get_master_info()
        print(f"Master info: {info}")
        
        # Create a file
        if client.create_file("/test/file.txt"):
            print("File created successfully")

        # Write data
        data = b"Hello, GFS!"
        bytes_written = client.write_file("/test/file.txt", data)
        print(f"Wrote {bytes_written} bytes")

        # Read data (will use load balancing if enabled)
        read_data = client.read_file("/test/file.txt")
        if read_data:
            print(f"Read {len(read_data)} bytes: {read_data.decode()}")

        # Append record
        offset = client.record_append("/test/file.txt", b"\nAppended line")
        print(f"Appended at offset {offset}")

        # List files (will use load balancing if enabled)
        files = client.list_files("/test")
        print(f"Files in /test: {files}")

        # Get metadata (will use load balancing if enabled)
        metadata = client.get_file_metadata("/test/file.txt")
        if metadata:
            print(f"File metadata: {metadata}")

        # Delete file
        if client.delete_file("/test/file.txt"):
            print("File deleted successfully")

"""
gRPC Client helpers for master to communicate with chunk servers
"""

import logging
import sys
import os
from typing import Optional

import grpc

# Add master directory and pb directory to path for imports
master_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
pb_dir = os.path.join(master_dir, 'pb')

if master_dir not in sys.path:
    sys.path.insert(0, master_dir)
if pb_dir not in sys.path:
    sys.path.insert(0, pb_dir)

logger = logging.getLogger(__name__)

# These will be imported once protobuf is generated
try:
    # Import gfs_pb2 and make it available as top-level module
    from pb import gfs_pb2
    sys.modules['gfs_pb2'] = gfs_pb2
    
    # Now import gfs_pb2_grpc
    from pb import gfs_pb2_grpc
except ImportError as e:
    # Stub classes
    class Stub:
        pass
    gfs_pb2 = Stub()
    gfs_pb2_grpc = Stub()


class ChunkServerClient:
    """Client for communicating with chunk servers"""
    
    def __init__(self, address: str, port: int):
        self.address = address
        self.port = port
        self.channel: Optional[grpc.Channel] = None
        self.stub: Optional[gfs_pb2_grpc.ChunkServerServiceStub] = None
    
    def connect(self):
        """Establish connection to chunk server"""
        try:
            self.channel = grpc.insecure_channel(f"{self.address}:{self.port}")
            # Create stub for chunk server service
            self.stub = gfs_pb2_grpc.ChunkServerServiceStub(self.channel)
            logger.debug(f"Connected to chunk server at {self.address}:{self.port}")
        except Exception as e:
            logger.error(f"Failed to connect to chunk server: {e}")
            raise
    
    def close(self):
        """Close connection"""
        if self.channel:
            self.channel.close()
    
    def read_chunk(self, chunk_handle: int, offset: int, length: int) -> Optional[bytes]:
        """Read from chunk server"""
        try:
            if not self.stub:
                return None
            
            request = gfs_pb2.ReadChunkRequest(
                chunk_handle=chunk_handle,
                offset=offset,
                length=length
            )
            response = self.stub.ReadChunk(request)
            
            if response.success:
                return response.data
            return None
            
        except Exception as e:
            logger.error(f"ReadChunk RPC failed: {e}")
            return None
    
    def write_chunk(self, chunk_handle: int, offset: int, data: bytes,
                   lease_id: int, is_primary: bool, expected_version: Optional[int] = None) -> int:
        """Write to chunk server with optional version check"""
        try:
            if not self.stub:
                return 0
            
            request = gfs_pb2.WriteChunkRequest(
                chunk_handle=chunk_handle,
                offset=offset,
                data=data,
                lease_id=lease_id,
                is_primary=is_primary
            )
            # Note: expected_version would need to be added to proto if needed
            # For now, version check happens on chunk server side via get_chunk_info call
            
            response = self.stub.WriteChunk(request)
            
            if response.success:
                return response.bytes_written
            raise Exception(response.error_message)
            
        except Exception as e:
            logger.error(f"WriteChunk RPC failed: {e}")
            raise
    
    def append_chunk(self, chunk_handle: int, data: bytes,
                    lease_id: int, is_primary: bool) -> tuple[int, int]:
        """Append to chunk server"""
        try:
            if not self.stub:
                return (0, 0)
            
            request = gfs_pb2.AppendChunkRequest(
                chunk_handle=chunk_handle,
                data=data,
                lease_id=lease_id,
                is_primary=is_primary
            )
            response = self.stub.AppendChunk(request)
            
            if response.success:
                return (response.offset, response.bytes_appended)
            raise Exception(response.error_message)
            
        except Exception as e:
            logger.error(f"AppendChunk RPC failed: {e}")
            raise
    
    def clone_chunk(self, chunk_handle: int, source_server: str, version: int) -> bool:
        """Clone chunk from another server"""
        try:
            if not self.stub:
                return False
            
            request = gfs_pb2.CloneChunkRequest(
                chunk_handle=chunk_handle,
                source_server=source_server,
                version=version
            )
            response = self.stub.CloneChunk(request)
            
            return response.success
            
        except Exception as e:
            logger.error(f"CloneChunk RPC failed: {e}")
            return False
    
    def get_chunk_info(self, chunk_handle: int):
        """Get chunk information"""
        try:
            if not self.stub:
                return None
            
            request = gfs_pb2.GetChunkInfoRequest(
                chunk_handle=chunk_handle
            )
            response = self.stub.GetChunkInfo(request)
            
            if response.success:
                return response.chunk_info
            return None
            
        except Exception as e:
            logger.error(f"GetChunkInfo RPC failed: {e}")
            return None


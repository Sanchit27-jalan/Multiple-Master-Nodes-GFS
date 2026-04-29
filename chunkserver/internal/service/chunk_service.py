"""
GFS Chunk Server Service Implementation - Complete gRPC Service Handlers
"""

import logging
import sys
import os
from typing import Optional

# Add chunkserver directory and pb directory to path for imports
chunkserver_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
pb_dir = os.path.join(chunkserver_dir, 'pb')

if chunkserver_dir not in sys.path:
    sys.path.insert(0, chunkserver_dir)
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


class ChunkServerServiceImpl:
    """Complete Chunk Server Service Implementation"""
    
    def __init__(self, chunk_server):
        self.chunk_server = chunk_server
    
    def ReadChunk(self, request, context):
        """Read data from a chunk"""
        try:
            chunk_handle = request.chunk_handle
            offset = request.offset
            length = request.length
            
            data, version, checksum = self.chunk_server.read_chunk(
                chunk_handle, offset, length
            )
            
            if data is None:
                return gfs_pb2.ReadChunkResponse(
                    success=False,
                    error_message=f"Chunk {chunk_handle} not found or invalid offset"
                )
            
            return gfs_pb2.ReadChunkResponse(
                success=True,
                data=data,
                version=version,
                checksum=checksum
            )
            
        except Exception as e:
            logger.error(f"ReadChunk error: {e}", exc_info=True)
            return gfs_pb2.ReadChunkResponse(
                success=False,
                error_message=str(e)
            )
    
    def WriteChunk(self, request, context):
        """Write data to a chunk with lease and version validation"""
        try:
            chunk_handle = request.chunk_handle
            offset = request.offset
            data = request.data
            lease_id = request.lease_id
            is_primary = request.is_primary
            # Note: expected_version would need to be added to proto if needed
            expected_version = getattr(request, 'expected_version', None)
            
            bytes_written = self.chunk_server.write_chunk(
                chunk_handle, offset, data, lease_id, is_primary, expected_version
            )
            
            return gfs_pb2.WriteChunkResponse(
                success=True,
                bytes_written=bytes_written
            )
            
        except ValueError as e:
            # Version conflict or invalid lease
            logger.warning(f"WriteChunk validation failed: {e}")
            return gfs_pb2.WriteChunkResponse(
                success=False,
                error_message=str(e)
            )
        except Exception as e:
            logger.error(f"WriteChunk error: {e}", exc_info=True)
            return gfs_pb2.WriteChunkResponse(
                success=False,
                error_message=str(e)
            )
    
    def AppendChunk(self, request, context):
        """Append data to a chunk"""
        try:
            chunk_handle = request.chunk_handle
            data = request.data
            lease_id = request.lease_id
            is_primary = request.is_primary
            
            offset, bytes_appended = self.chunk_server.append_chunk(
                chunk_handle, data, lease_id, is_primary
            )
            
            return gfs_pb2.AppendChunkResponse(
                success=True,
                offset=offset,
                bytes_appended=bytes_appended
            )
            
        except Exception as e:
            logger.error(f"AppendChunk error: {e}", exc_info=True)
            return gfs_pb2.AppendChunkResponse(
                success=False,
                error_message=str(e)
            )
    
    def CloneChunk(self, request, context):
        """Clone a chunk from another server"""
        try:
            chunk_handle = request.chunk_handle
            source_server = request.source_server
            version = request.version
            
            # In real implementation, would fetch chunk from source_server
            # For now, create empty chunk with specified version
            success = self.chunk_server.clone_chunk(
                chunk_handle, source_server, version
            )
            
            if success:
                # Fetch actual data from source server
                # This would be implemented with gRPC call to source_server
                logger.info(f"Cloned chunk {chunk_handle} from {source_server}")
            
            return gfs_pb2.CloneChunkResponse(
                success=success
            )
            
        except Exception as e:
            logger.error(f"CloneChunk error: {e}", exc_info=True)
            return gfs_pb2.CloneChunkResponse(
                success=False,
                error_message=str(e)
            )
    
    def GetChunkInfo(self, request, context):
        """Get information about a chunk"""
        try:
            chunk_handle = request.chunk_handle
            
            chunk = self.chunk_server.get_chunk_info(chunk_handle)
            if not chunk:
                return gfs_pb2.GetChunkInfoResponse(
                    success=False,
                    error_message=f"Chunk {chunk_handle} not found"
                )
            
            chunk_info = gfs_pb2.ChunkInfo(
                chunk_handle=chunk.handle,
                version=chunk.version,
                size=chunk.size,
                checksum=chunk.checksum
            )
            
            return gfs_pb2.GetChunkInfoResponse(
                success=True,
                chunk_info=chunk_info
            )
            
        except Exception as e:
            logger.error(f"GetChunkInfo error: {e}", exc_info=True)
            return gfs_pb2.GetChunkInfoResponse(
                success=False,
                error_message=str(e)
            )

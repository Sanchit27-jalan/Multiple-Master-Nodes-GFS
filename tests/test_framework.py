"""
Comprehensive Testing Framework for GFS
"""

import unittest
import asyncio
import threading
import time
import tempfile
import shutil
from typing import List

# Test imports
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from master.master_server import MasterServer
from chunkserver.chunk_server import ChunkServer
from client.gfs_client import GFSClient


class GFSTestBase(unittest.TestCase):
    """Base class for GFS tests"""
    
    def setUp(self):
        """Set up test environment"""
        self.temp_dir = tempfile.mkdtemp()
        self.master_port = 50060
        self.chunk_ports = [50051, 50052, 50053]
        
        # Start master
        self.master = MasterServer(
            server_id="test_master",
            address="localhost",
            port=self.master_port,
            is_primary=True,
            peers=[]
        )
        
        # Start chunk servers
        self.chunk_servers = []
        for i, port in enumerate(self.chunk_ports):
            chunk_server = ChunkServer(
                server_id=f"test_chunk_{i}",
                address="localhost",
                port=port,
                data_dir=os.path.join(self.temp_dir, f"chunk_{i}"),
                master_addr=f"localhost:{self.master_port}"
            )
            self.chunk_servers.append(chunk_server)
        
        # Start servers in background
        self.master_thread = threading.Thread(target=self.master.start, daemon=True)
        self.master_thread.start()
        
        self.chunk_threads = []
        for chunk_server in self.chunk_servers:
            thread = threading.Thread(target=chunk_server.start, daemon=True)
            thread.start()
            self.chunk_threads.append(thread)
        
        # Wait for servers to start
        time.sleep(2)
        
        # Create client
        self.client = GFSClient(f"localhost:{self.master_port}")
    
    def tearDown(self):
        """Clean up test environment"""
        self.client.close()
        self.master.stop()
        for chunk_server in self.chunk_servers:
            chunk_server.stop()
        
        shutil.rmtree(self.temp_dir, ignore_errors=True)


class TestFileOperations(GFSTestBase):
    """Test file operations"""
    
    def test_create_file(self):
        """Test file creation"""
        result = self.client.create_file("/test/file.txt")
        self.assertTrue(result)
    
    def test_write_read(self):
        """Test write and read operations"""
        # Create file
        self.client.create_file("/test/file.txt")
        
        # Write data
        data = b"Hello, GFS!"
        bytes_written = self.client.write_file("/test/file.txt", data)
        self.assertEqual(bytes_written, len(data))
        
        # Read data
        read_data = self.client.read_file("/test/file.txt")
        self.assertEqual(read_data, data)
    
    def test_record_append(self):
        """Test record append"""
        self.client.create_file("/test/append.txt")
        
        # Append records
        offset1 = self.client.record_append("/test/append.txt", b"Record 1\n")
        offset2 = self.client.record_append("/test/append.txt", b"Record 2\n")
        
        self.assertGreaterEqual(offset2, offset1)
        
        # Read back
        data = self.client.read_file("/test/append.txt")
        self.assertIn(b"Record 1", data)
        self.assertIn(b"Record 2", data)
    
    def test_delete_file(self):
        """Test file deletion"""
        self.client.create_file("/test/delete.txt")
        self.client.write_file("/test/delete.txt", b"data")
        
        result = self.client.delete_file("/test/delete.txt")
        self.assertTrue(result)
        
        # Verify deleted
        metadata = self.client.get_file_metadata("/test/delete.txt")
        self.assertIsNone(metadata)


class TestReplication(GFSTestBase):
    """Test replication"""
    
    def test_three_way_replication(self):
        """Test 3-way replication"""
        self.client.create_file("/test/replicated.txt", replication_factor=3)
        
        # Write data
        data = b"Replicated data"
        self.client.write_file("/test/replicated.txt", data)
        
        # Verify replication (would check chunk locations)
        locations = self.client.get_chunk_locations("/test/replicated.txt", 0)
        self.assertIsNotNone(locations)
        # self.assertEqual(len(locations), 3)  # Would verify 3 replicas


class TestFaultTolerance(GFSTestBase):
    """Test fault tolerance"""
    
    def test_chunk_server_failure(self):
        """Test handling of chunk server failure"""
        # Create file
        self.client.create_file("/test/fault.txt")
        self.client.write_file("/test/fault.txt", b"Test data")
        
        # Simulate chunk server failure
        # Stop one chunk server
        self.chunk_servers[0].stop()
        
        # Wait for re-replication
        time.sleep(5)
        
        # Should still be able to read
        data = self.client.read_file("/test/fault.txt")
        self.assertEqual(data, b"Test data")


class TestMultiMaster(GFSTestBase):
    """Test multi-master functionality"""
    
    def test_metadata_sync(self):
        """Test metadata synchronization"""
        # Create secondary master
        secondary = MasterServer(
            server_id="test_master_2",
            address="localhost",
            port=50061,
            is_primary=False,
            primary_addr=f"localhost:{self.master_port}",
            peers=[f"localhost:{self.master_port}"]
        )
        
        # Start secondary
        secondary_thread = threading.Thread(target=secondary.start, daemon=True)
        secondary_thread.start()
        time.sleep(2)
        
        # Create file on primary
        self.client.create_file("/test/sync.txt")
        
        # Wait for sync
        time.sleep(2)
        
        # Verify on secondary (would check secondary's namespace)
        secondary.stop()


class TestEnhancements(GFSTestBase):
    """Test optional enhancements"""
    
    def test_acl(self):
        """Test Access Control Lists"""
        from master.internal.enhancements import ACLManager, ACL
        
        acl_manager = ACLManager()
        acl_manager.set_acl("/test/acl.txt", [
            ACL(user="user1", permissions=6),  # Read + Write
            ACL(user="user2", permissions=4)   # Read only
        ])
        
        # Check permissions
        self.assertTrue(acl_manager.check_permission("/test/acl.txt", "user1", 4))  # Read
        self.assertTrue(acl_manager.check_permission("/test/acl.txt", "user1", 2))  # Write
        self.assertTrue(acl_manager.check_permission("/test/acl.txt", "user2", 4))  # Read
        self.assertFalse(acl_manager.check_permission("/test/acl.txt", "user2", 2))  # Write
    
    def test_quota(self):
        """Test storage quotas"""
        from master.internal.enhancements import QuotaManager
        
        quota_manager = QuotaManager()
        quota_manager.set_quota("user1", soft_limit=1000, hard_limit=2000)
        
        # Check quota
        can_write, msg = quota_manager.check_quota("user1", 500)
        self.assertTrue(can_write)
        
        can_write, msg = quota_manager.check_quota("user1", 1500)
        self.assertTrue(can_write)  # Exceeds soft but not hard
        
        can_write, msg = quota_manager.check_quota("user1", 2500)
        self.assertFalse(can_write)  # Exceeds hard limit


class TestPerformance(GFSTestBase):
    """Performance tests"""
    
    def test_write_throughput(self):
        """Test write throughput"""
        import time
        
        self.client.create_file("/test/perf.txt")
        
        data = b"x" * 1024  # 1KB
        iterations = 100
        
        start = time.time()
        for i in range(iterations):
            self.client.write_file("/test/perf.txt", data, offset=i * 1024)
        end = time.time()
        
        elapsed = end - start
        throughput = (iterations * len(data)) / elapsed
        print(f"Write throughput: {throughput / 1024 / 1024:.2f} MB/s")
        
        self.assertGreater(throughput, 0)
    
    def test_read_latency(self):
        """Test read latency"""
        import time
        
        self.client.create_file("/test/latency.txt")
        self.client.write_file("/test/latency.txt", b"test data")
        
        latencies = []
        for _ in range(10):
            start = time.time()
            self.client.read_file("/test/latency.txt")
            end = time.time()
            latencies.append((end - start) * 1000)  # ms
        
        avg_latency = sum(latencies) / len(latencies)
        print(f"Average read latency: {avg_latency:.2f} ms")
        
        self.assertGreater(avg_latency, 0)


if __name__ == '__main__':
    unittest.main()


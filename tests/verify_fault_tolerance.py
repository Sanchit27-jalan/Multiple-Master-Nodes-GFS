#!/usr/bin/env python3
"""
Fault Tolerance Verification Script
Tests:
1. Leader Election (Kill 1 master)
2. Quorum Loss (Kill 2 masters)
3. Node Recovery (Restart masters)
"""

import time
import sys
import os
import subprocess
import signal
import shutil

# Add project directory to path
project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if project_dir not in sys.path:
    sys.path.insert(0, project_dir)

from client.gfs_client import GFSClient

MASTERS = [
    {"port": 50060, "id": "master1"},
    {"port": 50061, "id": "master2"},
    {"port": 50062, "id": "master3"}
]

def get_master_pid(port):
    """Get PID of master process running on given port"""
    try:
        # Get all PIDs using the port
        result = subprocess.run(
            ['lsof', '-ti', f':{port}'],
            capture_output=True,
            text=True
        )
        if result.returncode == 0 and result.stdout.strip():
            pids = result.stdout.strip().split('\n')
            for pid in pids:
                try:
                    # Check command line for this PID
                    cmd_res = subprocess.run(
                        ['ps', '-p', pid, '-o', 'command='],
                        capture_output=True,
                        text=True
                    )
                    cmd_line = cmd_res.stdout.strip()
                    if "master_server.py" in cmd_line:
                        return int(pid)
                except:
                    continue
    except Exception:
        pass
    return None

def kill_master(port):
    """Kill master process on given port"""
    pid = get_master_pid(port)
    if pid:
        try:
            os.kill(pid, signal.SIGTERM)
            print(f"  ✓ Killed master on port {port} (PID: {pid})")
            time.sleep(2)
            return True
        except Exception as e:
            print(f"  ✗ Failed to kill master on port {port}: {e}")
            return False
    return False

def start_master(port, is_primary=False):
    """Start a master node"""
    print(f"  Starting master on port {port}...")
    
    # Create raft directory
    os.makedirs(os.path.join(project_dir, "data/raft"), exist_ok=True)
    
    cmd = [
        sys.executable, "-u", # Unbuffered output
        os.path.join(project_dir, "master", "master_server.py"),
        "--port", str(port)
    ]
    
    if is_primary:
        cmd.append("--is-primary")
        # Peers for primary
        peers = ",".join([f"localhost:{p}" for p in [50061, 50062]])
        cmd.extend(["--peers", peers])
    else:
        cmd.extend(["--primary-addr", "localhost:50060"])
        # Peers for secondary
        peers = ",".join([f"localhost:{p}" for p in [50060, 50061, 50062] if p != port])
        cmd.extend(["--peers", peers])
        
    # Start in background
    try:
        print(f"    Command: {' '.join(cmd)}")
        log_file = open(f"master_{port}.log", "a")
        log_file.write(f"\n\n=== STARTING MASTER {port} ===\n\n")
        subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
        time.sleep(2)
        print(f"  ✓ Master started on port {port}")
        return True
    except Exception as e:
        print(f"  ✗ Failed to start master: {e}")
        return False

CHUNK_SERVERS = [
    {"port": 50051, "dir": "data/chunk1"},
    {"port": 50052, "dir": "data/chunk2"},
    {"port": 50053, "dir": "data/chunk3"}
]

def start_chunkserver(port, data_dir):
    """Start a chunk server"""
    print(f"  Starting chunk server on port {port}...")
    
    # Create data directory
    os.makedirs(os.path.join(project_dir, data_dir), exist_ok=True)
    
    # Construct command
    cmd = [
        sys.executable,
        os.path.join(project_dir, "chunkserver", "chunk_server.py"),
        "--port", str(port),
        "--data-dir", os.path.join(project_dir, data_dir),
        "--master-addr", "localhost:50060"
    ]
    
    # Start in background
    try:
        log_file = open(f"chunkserver_{port}.log", "w")
        subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
        time.sleep(2)
        print(f"  ✓ Chunk server started on port {port}")
        return True
    except Exception as e:
        print(f"  ✗ Failed to start chunk server: {e}")
        return False

def get_leader(client):
    """Get current leader address"""
    try:
        info = client.get_master_info()
        # The client might return the primary it knows about, 
        # but we want to verify who the cluster thinks is leader
        # For now, trust the client's view which comes from the master it connected to
        return info.get('primary_master')
    except Exception:
        return None

def test_write(client, filename, data):
    """Test write operation"""
    try:
        if client.write_file(filename, data, 0) > 0:
            return True
    except Exception as e:
        print(f"    Write error: {e}")
    return False

def test_read(client, filename):
    """Test read operation"""
    try:
        return client.read_file(filename)
    except Exception as e:
        print(f"    Read error: {e}")
    return None

def cleanup():
    """Kill all started processes"""
    print("\n[Cleanup] Killing all processes...")
    subprocess.run(["pkill", "-f", "master_server.py"])
    subprocess.run(["pkill", "-f", "chunk_server.py"])

def run_test():
    print("=" * 60)
    print("FAULT TOLERANCE VERIFICATION")
    print("=" * 60)
    
    # Ensure clean state
    cleanup()
    time.sleep(2)
    
    print("\n[Setup] Starting Masters...")
    for m in MASTERS:
        start_master(m["port"], is_primary=(m["port"]==50060))
        
    print("\n[Setup] Starting Chunk Servers...")
    for c in CHUNK_SERVERS:
        start_chunkserver(c["port"], c["dir"])
    
    print("Waiting for cluster to stabilize (10s)...")
    time.sleep(10)
    
    client = None
    try:
        # Connect to cluster
        client = GFSClient("localhost:50060", enable_load_balancing=True)
        initial_leader = get_leader(client)
        print(f"Initial Leader: {initial_leader}")
        
        # Create test file
        print("\n[Step 1] Creating test file...")
        if client.create_file("/ft_test.txt"):
            print("  ✓ File created")
        else:
            print("  ✗ Failed to create file")
            return
            
        if test_write(client, "/ft_test.txt", b"Initial Data"):
            print("  ✓ Initial write successful")
        else:
            print("  ✗ Initial write failed")
            return

        # --- SCENARIO 1: KILL LEADER ---
        print("\n[Step 2] SCENARIO 1: Kill Leader (1/3 down)")
        leader_port = int(initial_leader.split(':')[1])
        kill_master(leader_port)
        
        print("  Waiting for election (10s)...")
        time.sleep(10)
        
        # Try to connect to a surviving node
        surviving_port = 50061 if leader_port == 50060 else 50060
        client = GFSClient(f"localhost:{surviving_port}", enable_load_balancing=True)
        
        new_leader = get_leader(client)
        print(f"  New Leader: {new_leader}")
        
        if new_leader and new_leader != initial_leader:
            print("  ✓ Leader election successful")
        else:
            print("  ✗ Leader election failed or unclear")
            
        # Verify Write
        if test_write(client, "/ft_test.txt", b"Data After Kill 1"):
            print("  ✓ Write successful (System Available)")
        else:
            print("  ✗ Write failed (System Unavailable)")

        # --- SCENARIO 2: KILL ANOTHER (QUORUM LOSS) ---
        print("\n[Step 3] SCENARIO 2: Kill Another Master (2/3 down)")
        # Find another running master
        second_victim_port = None
        for m in MASTERS:
            if m["port"] != leader_port and get_master_pid(m["port"]):
                second_victim_port = m["port"]
                break
        
        if second_victim_port:
            kill_master(second_victim_port)
        else:
            print("  ⚠ Could not find second master to kill")
            
        print("  Waiting for state update (5s)...")
        time.sleep(5)
        
        # Connect to the last standing master
        last_port = None
        for m in MASTERS:
            if m["port"] != leader_port and m["port"] != second_victim_port:
                last_port = m["port"]
                break
                
        print(f"  Connecting to last survivor: localhost:{last_port}")
        client = GFSClient(f"localhost:{last_port}", enable_load_balancing=True)
        
        # Verify Write (SHOULD FAIL)
        print("  Attempting Write (Should Fail)...")
        if test_write(client, "/ft_test.txt", b"Data No Quorum"):
            print("  ✗ Write succeeded (Unexpected - Split Brain Risk!)")
        else:
            print("  ✓ Write failed as expected (Quorum enforcement working)")
            
        # Verify Read (MIGHT SUCCEED - Stale Read)
        print("  Attempting Read...")
        data = test_read(client, "/ft_test.txt")
        if data:
            print(f"  ✓ Read successful: {data}")
        else:
            print("  - Read failed (Acceptable)")

        # --- SCENARIO 3: RECOVERY ---
        print("\n[Step 4] SCENARIO 3: Node Recovery")
        # Restart the second victim (restoring quorum)
        start_master(second_victim_port)
        print("  Waiting for rejoin (10s)...")
        time.sleep(10)
        
        # Verify Write (SHOULD SUCCEED)
        print("  Attempting Write (Should Succeed)...")
        # Reconnect to refresh metadata
        client = GFSClient(f"localhost:{last_port}", enable_load_balancing=True)
        
        if test_write(client, "/ft_test.txt", b"Data After Recovery"):
            print("  ✓ Write successful (Quorum Restored)")
        else:
            print("  ✗ Write failed (Recovery failed)")
            
        # Restart original leader
        start_master(leader_port)
        print("  Restarted original leader")
        time.sleep(5)
        
        print("\n[Summary] Test Complete")
        cleanup()
        
    except Exception as e:
        print(f"\n✗ Test crashed: {e}")
        import traceback
        traceback.print_exc()
        cleanup()

if __name__ == "__main__":
    run_test()

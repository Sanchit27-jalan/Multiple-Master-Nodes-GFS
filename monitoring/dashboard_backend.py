import os
import sys
import logging
import grpc
from flask import Flask, render_template, jsonify
from flask_cors import CORS

# Add project root to path
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

# Import protobufs (after path setup)
# We need to handle the case where pb files are in master/pb
master_pb_dir = os.path.join(project_root, 'master', 'pb')
if master_pb_dir not in sys.path:
    sys.path.insert(0, master_pb_dir)

try:
    import gfs_pb2
    import gfs_pb2_grpc
except ImportError:
    # Fallback if not found in master/pb, try local pb if exists
    try:
        from pb import gfs_pb2, gfs_pb2_grpc
    except ImportError:
        print("Error: Could not import protobuf modules. Run 'make proto' first.")
        sys.exit(1)

app = Flask(__name__, static_folder='static', template_folder='templates')
CORS(app)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
MASTER_ADDRESS = os.environ.get('MASTER_ADDRESS', 'localhost:50060')

def get_system_status():
    """Fetch system status from Master"""
    try:
        channel = grpc.insecure_channel(MASTER_ADDRESS)
        stub = gfs_pb2_grpc.GFSServiceStub(channel)
        
        response = stub.GetSystemStatus(gfs_pb2.GetSystemStatusRequest(), timeout=2.0)
        
        if not response.success:
            return {'error': response.error_message}
            
        # Convert to dict
        chunk_servers = []
        for cs in response.chunk_servers:
            chunk_servers.append({
                'id': cs.id,
                'address': f"{cs.address}:{cs.port}",
                'status': cs.status,
                'total_space': cs.total_space,
                'free_space': cs.free_space,
                'used_space': cs.total_space - cs.free_space,
                'chunk_count': cs.chunk_count,
                'last_heartbeat': cs.last_heartbeat
            })
            
        masters = []
        for m in response.masters:
            masters.append({
                'id': m.id,
                'address': f"{m.address}:{m.port}",
                'is_leader': m.is_leader,
                'is_alive': m.is_alive
            })
            
        return {
            'chunk_servers': chunk_servers,
            'masters': masters,
            'stats': {
                'total_files': response.total_files,
                'total_chunks': response.total_chunks,
                'total_capacity': response.total_capacity,
                'used_capacity': response.used_capacity
            }
        }
        
    except grpc.RpcError as e:
        logger.error(f"gRPC error: {e}")
        return {'error': f"Failed to connect to Master at {MASTER_ADDRESS}"}
    except Exception as e:
        logger.error(f"Error fetching status: {e}")
        return {'error': str(e)}

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/status')
def status():
    return jsonify(get_system_status())

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5001))
    app.run(host='0.0.0.0', port=port, debug=True)

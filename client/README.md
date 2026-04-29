# GFS Python Client

This directory contains the Python client library for interacting with the GFS (Google File System) implementation.

## Installation

```bash
pip install -r requirements.txt
```

## Usage

```python
from gfs_client import GFSClient

# Create a client
with GFSClient("localhost:50060") as client:
    # Create a file
    client.create_file("/test/file.txt")
    
    # Write data
    client.write_file("/test/file.txt", b"Hello, GFS!")
    
    # Read data
    data = client.read_file("/test/file.txt")
    print(data)
    
    # Append record
    client.record_append("/test/file.txt", b"\nNew line")
    
    # List files
    files = client.list_files("/test")
    
    # Get metadata
    metadata = client.get_file_metadata("/test/file.txt")
    
    # Delete file
    client.delete_file("/test/file.txt")
```

## API Reference

### GFSClient

#### Methods

- `create_file(file_path, replication_factor=3)`: Create a new file
- `read_file(file_path, offset=0, length=-1)`: Read data from a file
- `write_file(file_path, data, offset=0)`: Write data to a file
- `record_append(file_path, data)`: Atomically append a record
- `delete_file(file_path)`: Delete a file
- `list_files(directory_path="/", recursive=False)`: List files in a directory
- `get_file_metadata(file_path)`: Get file metadata
- `get_chunk_locations(file_path, chunk_index=0)`: Get chunk locations

## Note

This client requires the protobuf code to be generated first. Run `make proto` from the project root to generate the necessary Python gRPC code.


from client.gfs_client import GFSClient

with GFSClient("localhost:50060") as client:
    client.create_file("/test.txt")
    client.write_file("/test.txt", b"Hello World")
    print(client.read_file("/test.txt"))
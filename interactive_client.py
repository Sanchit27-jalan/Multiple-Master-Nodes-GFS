#!/usr/bin/env python3
import cmd
import sys
import os
import shlex

# Add project directory to path
project_dir = os.path.dirname(os.path.abspath(__file__))
if project_dir not in sys.path:
    sys.path.insert(0, project_dir)

from client.gfs_client import GFSClient

class GFSInteractiveClient(cmd.Cmd):
    intro = 'Welcome to the GFS Interactive Client.   Type help or ? to list commands.\n'
    prompt = '(gfs) '
    
    def __init__(self):
        super().__init__()
        self.client = None
        self.master_addr = "localhost:50060"
        self.load_balancing = True
        # Connect to any master - it will discover the current leader
        self.do_connect(self.master_addr)

    def do_connect(self, arg):
        """Connect to GFS master. Usage: connect [host:port] [--no-lb]"""
        args = shlex.split(arg) if arg.strip() else []
        addr = self.master_addr
        enable_lb = True
        
        # Parse arguments
        if args:
            if '--no-lb' in args:
                enable_lb = False
                args.remove('--no-lb')
            if args:
                addr = args[0]
        
        try:
            if self.client:
                self.client.close()
            self.client = GFSClient(addr, enable_load_balancing=enable_lb)
            self.master_addr = addr
            self.load_balancing = enable_lb
            print(f"Connected to master at {addr}")
            if enable_lb:
                info = self.client.get_master_info()
                print(f"  Primary: {info['primary_master']}")
                if info['secondary_masters']:
                    print(f"  Secondaries: {', '.join(info['secondary_masters'])}")
                    print(f"  Load balancing: ENABLED (reads will use secondaries)")
                else:
                    print(f"  Load balancing: ENABLED (no secondaries found)")
            else:
                print(f"  Load balancing: DISABLED")
        except Exception as e:
            print(f"Failed to connect: {e}")

    def do_create(self, arg):
        """Create a file. Usage: create <path> [replication_factor]"""
        # Strip whitespace and handle trailing backslashes
        arg = arg.strip().rstrip('\\')
        if not arg:
            print("Usage: create <path> [replication_factor]")
            return
        
        try:
            args = shlex.split(arg)
        except ValueError as e:
            print(f"Error parsing arguments: {e}")
            print("Usage: create <path> [replication_factor]")
            return
        
        if not args:
            print("Usage: create <path> [replication_factor]")
            return
        
        path = args[0]
        rep_factor = int(args[1]) if len(args) > 1 else 3
        
        if self.client.create_file(path, rep_factor):
            print(f"File {path} created successfully")
        else:
            print(f"Failed to create file {path}")

    def do_write(self, arg):
        """Write to a file. Usage: write <path> <data> [offset]"""
        args = shlex.split(arg)
        if len(args) < 2:
            print("Usage: write <path> <data> [offset]")
            return
        
        path = args[0]
        data = args[1].encode()
        offset = int(args[2]) if len(args) > 2 else 0
        
        bytes_written = self.client.write_file(path, data, offset)
        if bytes_written >= 0:
            print(f"Wrote {bytes_written} bytes to {path}")
        else:
            print(f"Failed to write to {path}")

    def do_read(self, arg):
        """Read from a file. Usage: read <path> [offset] [length]"""
        args = shlex.split(arg)
        if not args:
            print("Usage: read <path> [offset] [length]")
            return
        
        path = args[0]
        offset = int(args[1]) if len(args) > 1 else 0
        length = int(args[2]) if len(args) > 2 else -1
        
        data = self.client.read_file(path, offset, length)
        if data is not None:
            print(f"Read {len(data)} bytes:")
            print(f"'{data.decode(errors='replace')}'")
        else:
            print(f"Failed to read from {path}")

    def do_append(self, arg):
        """Append to a file. Usage: append <path> <data>"""
        args = shlex.split(arg)
        if len(args) < 2:
            print("Usage: append <path> <data>")
            return
        
        path = args[0]
        data = args[1].encode()
        
        offset = self.client.record_append(path, data)
        if offset >= 0:
            print(f"Appended data at offset {offset}")
        else:
            print(f"Failed to append to {path}")

    def do_delete(self, arg):
        """Delete a file. Usage: delete <path>"""
        path = arg.strip()
        if not path:
            print("Usage: delete <path>")
            return
        
        if self.client.delete_file(path):
            print(f"File {path} deleted successfully")
        else:
            print(f"Failed to delete file {path}")

    def do_list(self, arg):
        """List files. Usage: list [path]"""
        path = arg.strip() or "/"
        files = self.client.list_files(path)
        print(f"Files in {path}:")
        for f in files:
            print(f"  {f}")

    def do_info(self, arg):
        """Get file metadata. Usage: info <path>"""
        path = arg.strip()
        if not path:
            print("Usage: info <path>")
            return
        
        meta = self.client.get_file_metadata(path)
        if meta:
            print("Metadata:")
            print(f"  Path: {meta.get('path')}")
            # print(f"  Size: {meta.get('size')}")
            print(f"  Created: {meta.get('created_time')}")
            print(f"  Modified: {meta.get('modified_time')}")
            print("  Chunks:")
            for chunk in meta.get('chunks', []):
                print(f"    Handle: {chunk['handle']}, Version: {chunk['version']}, Size: {chunk['size']}")
        else:
            print(f"Failed to get metadata for {path}")

    def do_masters(self, arg):
        """Show master nodes information. Usage: masters"""
        if not self.client:
            print("Not connected to any master")
            return
        
        info = self.client.get_master_info()
        print("Master Nodes Information:")
        print(f"  Primary Master: {info['primary_master']}")
        print(f"  Secondary Masters: {', '.join(info['secondary_masters']) if info['secondary_masters'] else 'None'}")
        print(f"  Load Balancing: {'ENABLED' if info['load_balancing_enabled'] else 'DISABLED'}")
        print(f"  Total Masters: {len(info['all_masters'])}")
        
        if info['request_counts']:
            print("\nRequest Statistics:")
            for master, count in info['request_counts'].items():
                load = info['master_loads'].get(master, 0.0)
                print(f"  {master}: {count} requests, load: {load:.2f} req/s")

    def do_exit(self, arg):
        """Exit the client"""
        print("Bye!")
        return True
    
    def do_quit(self, arg):
        """Exit the client"""
        return self.do_exit(arg)

if __name__ == '__main__':
    try:
        GFSInteractiveClient().cmdloop()
    except KeyboardInterrupt:
        print("\nBye!")

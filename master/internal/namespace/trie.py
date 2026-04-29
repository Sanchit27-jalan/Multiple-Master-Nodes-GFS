"""
Trie-based namespace management for GFS
"""

from typing import Optional, Dict, List
import threading
import time


class FileMetadata:
    """File metadata storage"""
    def __init__(self, path: str, is_directory: bool = False, size: int = 0,
                 created_time: Optional[int] = None, modified_time: Optional[int] = None,
                 chunks: Optional[List['ChunkInfo']] = None, permissions: Optional['Permissions'] = None,
                 owner: str = "", group: str = ""):
        self.path = path
        self.is_directory = is_directory
        self.size = size
        self.created_time = created_time or int(time.time())
        self.modified_time = modified_time or int(time.time())
        self.chunks = chunks or []
        self.permissions = permissions or Permissions(6, 4, 4)  # 0644 default
        self.owner = owner
        self.group = group


class Permissions:
    """File permissions"""
    def __init__(self, user: int = 6, group: int = 4, other: int = 4):
        self.user = user  # Read(4), Write(2), Execute(1)
        self.group = group
        self.other = other


class ChunkInfo:
    """Chunk information"""
    def __init__(self, handle: int, version: int = 1, size: int = 0, index: int = 0):
        self.handle = handle
        self.version = version
        self.size = size
        self.index = index


class TrieNode:
    """Node in the Trie data structure"""
    def __init__(self):
        self.children: Dict[str, 'TrieNode'] = {}
        self.is_file = False
        self.metadata: Optional[FileMetadata] = None
        self.lock = threading.RLock()


class NamespaceTrie:
    """Thread-safe Trie for file system namespace"""
    def __init__(self):
        self.root = TrieNode()
        self.lock = threading.RLock()

    def split_path(self, path: str) -> List[str]:
        """Split a path into components"""
        path = path.lstrip('/')
        if not path:
            return []
        return path.split('/')

    def find_node(self, path: str) -> Optional[TrieNode]:
        """Find a node in the trie"""
        parts = self.split_path(path)
        current = self.root

        for part in parts:
            if not part:
                continue
            if part not in current.children:
                return None
            current = current.children[part]

        return current

    def create_path(self, path: str, is_directory: bool = False, 
                   metadata: Optional[FileMetadata] = None) -> None:
        """Create a path in the Trie (file or directory)"""
        with self.lock:
            parts = self.split_path(path)
            current = self.root

            for i, part in enumerate(parts):
                if not part:
                    continue

                if part not in current.children:
                    current.children[part] = TrieNode()

                current = current.children[part]

                # If this is the last part, set it as file/directory
                if i == len(parts) - 1:
                    current.is_file = not is_directory
                    if metadata:
                        current.metadata = metadata
                    else:
                        current.metadata = FileMetadata(
                            path=path,
                            is_directory=is_directory
                        )

    def get_metadata(self, path: str) -> Optional[FileMetadata]:
        """Retrieve metadata for a path"""
        with self.lock:
            node = self.find_node(path)
            if node is None or node.metadata is None:
                return None
            return node.metadata

    def delete_path(self, path: str) -> None:
        """Remove a path from the Trie"""
        with self.lock:
            parts = self.split_path(path)
            if not parts:
                return

            # Find parent node
            parent = self.root
            for i in range(len(parts) - 1):
                if not parts[i]:
                    continue
                if parts[i] not in parent.children:
                    return  # Path doesn't exist
                parent = parent.children[parts[i]]

            # Delete the node
            last_part = parts[-1]
            if last_part in parent.children:
                del parent.children[last_part]

    def list_directory(self, path: str, recursive: bool = False) -> List[str]:
        """List all files and directories in a given path"""
        with self.lock:
            node = self.find_node(path)
            if node is None:
                return []

            results = []
            self._list_node(node, path, recursive, results)
            return results

    def _list_node(self, node: TrieNode, current_path: str, recursive: bool, results: List[str]) -> None:
        """Helper to recursively list nodes"""
        with node.lock:
            for name, child in node.children.items():
                child_path = current_path
                if child_path != "/":
                    child_path += "/"
                child_path += name

                if child.metadata:
                    results.append(child_path)

                if recursive and child.metadata and child.metadata.is_directory:
                    self._list_node(child, child_path, recursive, results)

    def update_metadata(self, path: str, updater) -> None:
        """Update metadata for a path"""
        with self.lock:
            node = self.find_node(path)
            if node is None:
                return

            if node.metadata is None:
                node.metadata = FileMetadata(path=path)

            updater(node.metadata)

    def exists(self, path: str) -> bool:
        """Check if a path exists"""
        with self.lock:
            node = self.find_node(path)
            return node is not None and node.metadata is not None


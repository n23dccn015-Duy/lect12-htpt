"""Server: VFS/File Handle, Close-to-Open và HDFS 2 bản sao."""
import hashlib
import json
import socketserver
import threading
import time
import uuid
from pathlib import Path

CHUNK_SIZE = 32  # Kích thước nhỏ để dễ quan sát trong bài lab.
NODE_NAMES = ("DataNode_1", "DataNode_2", "DataNode_3")


class DFSState:
    def __init__(self, root):
        self.lock = threading.RLock()
        self.root = Path(root)
        self.nodes = {name: True for name in NODE_NAMES}
        for name in NODE_NAMES:
            (self.root / name).mkdir(parents=True, exist_ok=True)
        self.files = {}
        self.paths = {}
        self.hdfs = {}
        self._new_file("/docs/file.txt", "Noi dung ban dau cua tep.")

    def _new_file(self, path, content):
        handle = "0x" + uuid.uuid4().hex[:8].upper()
        self.files[handle] = {"path": path, "content": content,
                              "mtime": time.time_ns(), "version": 1}
        self.paths[path] = handle

    def _file(self, handle):
        if handle not in self.files:
            raise ValueError("FileHandle không tồn tại")
        return self.files[handle]

    def _chunk_path(self, node, file_id, chunk_id):
        return self.root / node / f"lab12_{file_id}_chunk_{chunk_id}.bin"

    def _put_hdfs(self, name, content):
        if not name or name in self.hdfs:
            raise ValueError("Tên tệp rỗng hoặc tệp đã tồn tại")
        data = content.encode("utf-8")
        if not data:
            raise ValueError("Tệp cần có nội dung")
        file_id = hashlib.sha256(name.encode("utf-8")).hexdigest()[:10]
        chunks = []
        for index, start in enumerate(range(0, len(data), CHUNK_SIZE)):
            part = data[start:start + CHUNK_SIZE]
            active = [n for n in NODE_NAMES if self.nodes[n]]
            if len(active) < 2:
                raise RuntimeError("Không đủ 2 DataNode hoạt động")
            node_a = active[index % len(active)]
            node_b = active[(index + 1) % len(active)]
            chunk_id = 104 + index
            for node in (node_a, node_b):
                self._chunk_path(node, file_id, chunk_id).write_bytes(part)
            chunks.append({"id": chunk_id, "nodes": [node_a, node_b],
                           "checksum": hashlib.sha256(part).hexdigest()})
            print(f"[HDFS_MASTER] Chunk {chunk_id}: {node_a}, {node_b} (2x)", flush=True)
        self.hdfs[name] = {"file_id": file_id, "chunks": chunks}
        return {"chunks": len(chunks), "layout": self._layout(name)}

    def _layout(self, name):
        return [{"chunk": c["id"], "replicas": [n for n in c["nodes"] if self.nodes[n]]}
                for c in self.hdfs[name]["chunks"]]

    def _read_hdfs(self, name):
        if name not in self.hdfs:
            raise ValueError("Không tìm thấy tệp HDFS")
        meta = self.hdfs[name]
        parts = []
        for chunk in meta["chunks"]:
            valid = None
            for node in chunk["nodes"]:
                if not self.nodes[node]:
                    continue
                path = self._chunk_path(node, meta["file_id"], chunk["id"])
                if path.exists():
                    raw = path.read_bytes()
                    if hashlib.sha256(raw).hexdigest() == chunk["checksum"]:
                        valid = raw
                        break
            if valid is None:
                raise RuntimeError(f"Mất hoặc hỏng toàn bộ bản sao chunk {chunk['id']}")
            parts.append(valid)
        return b"".join(parts).decode("utf-8")

    def _fail_node(self, node):
        if node not in self.nodes or not self.nodes[node]:
            raise ValueError("DataNode không hợp lệ hoặc đã dừng")
        self.nodes[node] = False
        print(f"[HDFS_MASTER] {node} failed!", flush=True)
        restored = 0
        for name, meta in self.hdfs.items():
            for chunk in meta["chunks"]:
                if node not in chunk["nodes"]:
                    continue
                chunk["nodes"].remove(node)
                candidates = [n for n in NODE_NAMES if self.nodes[n] and n not in chunk["nodes"]]
                sources = [n for n in chunk["nodes"] if self.nodes[n]]
                if not sources or not candidates:
                    raise RuntimeError("Không thể khôi phục 2 bản sao")
                source, target = sources[0], candidates[0]
                raw = self._chunk_path(source, meta["file_id"], chunk["id"]).read_bytes()
                if hashlib.sha256(raw).hexdigest() != chunk["checksum"]:
                    raise RuntimeError("Chunk nguồn bị lỗi checksum")
                self._chunk_path(target, meta["file_id"], chunk["id"]).write_bytes(raw)
                chunk["nodes"].append(target)
                restored += 1
                print(f"[HDFS_MASTER] Re-replicating Chunk {chunk['id']} "
                      f"to {target} (2x restored).", flush=True)
        return {"restored_chunks": restored, "active_nodes": [n for n in NODE_NAMES if self.nodes[n]]}

    def handle(self, message):
        action = message.get("action")
        with self.lock:
            print(f"[SERVER] RPC {action}", flush=True)
            if action == "LOOKUP":
                path = message.get("path", "")
                if path not in self.paths:
                    raise ValueError("Đường dẫn không tồn tại")
                return {"handle": self.paths[path]}
            if action in ("OPEN", "GETATTR", "READ", "WRITE"):
                item = self._file(message.get("handle"))
                if action == "OPEN":
                    return {"content": item["content"], "mtime": item["mtime"], "version": item["version"]}
                if action == "GETATTR":
                    return {"mtime": item["mtime"], "version": item["version"]}
                if action == "READ":
                    return {"content": item["content"], "mtime": item["mtime"], "version": item["version"]}
                content = message.get("content")
                if not isinstance(content, str):
                    raise ValueError("Nội dung phải là chuỗi")
                item["content"] = content
                item["mtime"] = max(time.time_ns(), item["mtime"] + 1)
                item["version"] += 1
                print(f"[SERVER] WRITE {message['handle']} mtime={item['mtime']}", flush=True)
                return {"mtime": item["mtime"], "version": item["version"]}
            if action == "HDFS_PUT":
                return self._put_hdfs(message.get("name", ""), message.get("content", ""))
            if action == "HDFS_GET":
                return {"content": self._read_hdfs(message.get("name", ""))}
            if action == "HDFS_STATUS":
                return {"nodes": self.nodes.copy(),
                        "files": {name: self._layout(name) for name in self.hdfs}}
            if action == "HDFS_FAIL_NODE":
                return self._fail_node(message.get("node", ""))
            raise ValueError("RPC không hợp lệ")


class TCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            line = self.rfile.readline(2_000_000)
            msg = json.loads(line.decode("utf-8"))
            result = {"ok": True, **self.server.state.handle(msg)}
        except Exception as exc:
            result = {"ok": False, "error": str(exc)}
        self.wfile.write((json.dumps(result, ensure_ascii=False) + "\n").encode("utf-8"))


def serve(port_queue, root):
    with TCPServer(("127.0.0.1", 0), Handler) as srv:
        srv.state = DFSState(root)
        port_queue.put(srv.server_address[1])
        print(f"[SERVER] TCP 127.0.0.1:{srv.server_address[1]}", flush=True)
        srv.serve_forever(poll_interval=0.1)

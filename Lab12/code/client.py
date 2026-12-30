"""Mỗi tiến trình client giữ cache của riêng mình và gọi TCP RPC."""
import time
from rpc import request

TTL = 0.60  # giây; sử dụng TTL nhỏ để demo nhanh.


class DFSClient:
    def __init__(self, name, host, port):
        self.name = name
        self.host = host
        self.port = port
        self.handle = None
        self.cache = None
        self.dirty = False

    def rpc(self, action, **kwargs):
        return request(self.host, self.port, action, **kwargs)

    def log(self, text):
        print(f"[{self.name}] {text}", flush=True)

    def lookup_open_read(self):
        self.handle = self.rpc("LOOKUP", path="/docs/file.txt")["handle"]
        self.log(f"LOOKUP /docs/file.txt -> FileHandle {self.handle}")
        self.open()
        return self.read()

    def open(self):
        # Mỗi lần OPEN kiểm tra với server; tránh dùng cache cũ qua phiên mở mới.
        result = self.rpc("OPEN", handle=self.handle)
        self.cache = {"content": result["content"], "mtime": result["mtime"],
                      "version": result["version"], "expires": time.monotonic() + TTL}
        self.dirty = False
        self.log(f"OPEN -> mtime={self.cache['mtime']}; cache đã nhận dữ liệu")

    def read(self):
        if self.cache is None:
            raise ValueError("Chưa OPEN tệp")
        if time.monotonic() >= self.cache["expires"]:
            attr = self.rpc("GETATTR", handle=self.handle)
            if attr["mtime"] != self.cache["mtime"]:
                self.log("READ -> TTL hết hạn; mtime thay đổi; làm mới cache")
                latest = self.rpc("READ", handle=self.handle)
                self.cache.update({"content": latest["content"], "mtime": latest["mtime"],
                                   "version": latest["version"]})
            else:
                self.log("READ -> TTL hết hạn; mtime không đổi")
            self.cache["expires"] = time.monotonic() + TTL
        else:
            self.log("READ -> cache đang còn TTL")
        self.log(f"Nội dung: {self.cache['content']}")
        return self.cache["content"]

    def write_close(self, new_data):
        self.handle = self.rpc("LOOKUP", path="/docs/file.txt")["handle"]
        self.open()
        self.cache["content"] = new_data
        self.dirty = True
        self.log("WRITE -> sửa nội dung ở cache cục bộ")
        if self.dirty:
            updated = self.rpc("WRITE", handle=self.handle, content=self.cache["content"])
            self.cache["mtime"] = updated["mtime"]
            self.cache["version"] = updated["version"]
            self.dirty = False
            self.log(f"CLOSE -> đẩy thay đổi lên server (mtime={updated['mtime']})")
        return new_data


def worker(name, host, port, jobs, results):
    client = DFSClient(name, host, port)
    while True:
        task = jobs.get()
        if task["action"] == "EXIT":
            break
        try:
            action = task["action"]
            if action == "READY":
                value = True
            elif action == "OPEN_READ":
                value = client.lookup_open_read()
            elif action == "WRITE_CLOSE":
                value = client.write_close(task["content"])
            elif action == "READ":
                value = client.read()
            elif action == "REOPEN_READ":
                client.open()
                value = client.read()
            elif action == "HDFS_PUT":
                value = client.rpc("HDFS_PUT", name=task["name"], content=task["content"])
                client.log(f"HDFS_PUT -> {value['chunks']} chunks, 2 bản sao/chunk")
            elif action == "HDFS_FAIL_NODE":
                value = client.rpc("HDFS_FAIL_NODE", node=task["node"])
                client.log(f"FAIL {task['node']} -> khôi phục {value['restored_chunks']} chunks")
            elif action == "HDFS_GET":
                value = client.rpc("HDFS_GET", name=task["name"])["content"]
                client.log(f"HDFS_GET -> {value}")
            elif action == "HDFS_STATUS":
                value = client.rpc("HDFS_STATUS")
                for filename, layout in value["files"].items():
                    client.log(f"HDFS {filename}:")
                    for chunk in layout:
                        replicas = ", ".join(chunk["replicas"])
                        client.log(f"  Chunk {chunk['chunk']} -> {replicas}")
            else:
                raise ValueError(f"Bước không hợp lệ: {action}")
            results.put({"name": name, "ok": True, "value": value})
        except Exception as exc:
            results.put({"name": name, "ok": False, "error": str(exc)})

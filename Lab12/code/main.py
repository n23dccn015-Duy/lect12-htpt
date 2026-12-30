"""Lab 12: một server và ba client tiến trình, giao tiếp bằng TCP Socket."""
import multiprocessing as mp
import tempfile
import time
from pathlib import Path
from server import serve
from client import worker, TTL


def main():
    data_dir = Path(__file__).resolve().parent.parent / "data_nodes"
    data_dir.mkdir(exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="run_", dir=data_dir))
    print(f"[SYSTEM] Thư mục chunk: data_nodes/{root.name}", flush=True)
    port_queue = mp.Queue()
    server = mp.Process(target=serve, args=(port_queue, root), name="DFS-Server")
    server.start()
    clients = {}
    result_queue = mp.Queue()
    try:
        port = port_queue.get(timeout=10)
        for num in range(1, 4):
            label = f"CLIENT_{num}"
            jobs = mp.Queue()
            process = mp.Process(target=worker,
                                 args=(label, "127.0.0.1", port, jobs, result_queue), name=label)
            process.start()
            clients[label] = (process, jobs)

        def step(client_name, action, **args):
            clients[client_name][1].put({"action": action, **args})
            result = result_queue.get(timeout=15)
            if result["name"] != client_name or not result["ok"]:
                raise RuntimeError(f"{client_name} / {action}: {result.get('error', result)}")
            return result["value"]

        print("\n=== NFS: FileHandle, RPC và Close-to-Open ===", flush=True)
        # Finish starting all workers before timing the short cache interval.
        for client_name in clients:
            step(client_name, "READY")
        old = step("CLIENT_1", "OPEN_READ")
        new_text = "Noi dung moi do CLIENT_2 cap nhat."
        step("CLIENT_2", "WRITE_CLOSE", content=new_text)
        cached = step("CLIENT_1", "READ")
        if cached != old:
            raise RuntimeError("Dữ liệu cache trước TTL không đúng")
        time.sleep(TTL + 0.20)
        latest = step("CLIENT_1", "READ")
        if latest != new_text:
            raise RuntimeError("TTL validation không cập nhật dữ liệu")
        opened = step("CLIENT_3", "OPEN_READ")
        if opened != new_text:
            raise RuntimeError("OPEN chưa lấy phiên bản mới")

        print("\n=== HDFS: Chia chunk, 2x và phục hồi DataNode ===", flush=True)
        data = "Du lieu HDFS: " + ("1234567890-" * 12)
        step("CLIENT_3", "HDFS_PUT", name="demo.txt", content=data)
        step("CLIENT_3", "HDFS_STATUS")
        step("CLIENT_2", "HDFS_FAIL_NODE", node="DataNode_2")
        status = step("CLIENT_3", "HDFS_STATUS")
        for chunk in status["files"]["demo.txt"]:
            if len(chunk["replicas"]) != 2 or "DataNode_2" in chunk["replicas"]:
                raise RuntimeError("Chưa phục hồi đủ 2 bản sao")
        restored = step("CLIENT_3", "HDFS_GET", name="demo.txt")
        if restored != data:
            raise RuntimeError("Nội dung HDFS không khớp sau khi phục hồi")
        print("\n=== HOÀN THÀNH: NFS và HDFS hoạt động theo kịch bản lab ===", flush=True)
    finally:
        for process, jobs in clients.values():
            if process.is_alive():
                jobs.put({"action": "EXIT"})
        for process, _ in clients.values():
            process.join(timeout=3)
            if process.is_alive():
                process.terminate()
                process.join(timeout=2)
        if server.is_alive():
            server.terminate()
            server.join(timeout=3)


if __name__ == "__main__":
    mp.freeze_support()
    main()

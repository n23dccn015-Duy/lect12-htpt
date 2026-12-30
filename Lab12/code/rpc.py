"""Giao tiếp RPC đơn giản bằng TCP Socket và JSON từng dòng."""
import json
import socket


def request(host, port, action, **payload):
    message = {"action": action, **payload}
    with socket.create_connection((host, port), timeout=5) as conn:
        conn.settimeout(5)
        conn.sendall((json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8"))
        with conn.makefile("r", encoding="utf-8") as stream:
            line = stream.readline()
    if not line:
        raise ConnectionError("Server không phản hồi")
    result = json.loads(line)
    if not result.get("ok", False):
        raise RuntimeError(result.get("error", "RPC thất bại"))
    return result

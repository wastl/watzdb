#!/usr/bin/env python3
"""
WatzDB Python client that talks directly to Watzup (proxy) — no Watzmann lookup.

- Dynamically compiles gRPC Python stubs from repo-local proto/ on first import
  using grpc_tools.protoc into clients/python/_gen/.
- Provides a simple client with retry/backoff and deadline handling.

Requirements (install if missing):
  pip install grpcio grpcio-tools protobuf

Usage example:
  from clients.python.watzdb_pyclient import WatzDBClient
  c = WatzDBClient(["localhost:50071", "localhost:50072"])  # any Watzup endpoints
  c.put("k", b"v")
  print(c.get("k"))
"""
import os
import sys
import time
import random
import pathlib
import importlib
import subprocess
from dataclasses import dataclass
from typing import Iterable, List, Optional, Tuple

import grpc  # type: ignore

# Repo paths
REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
PROTO_DIR = REPO_ROOT / "proto"
GEN_DIR = pathlib.Path(__file__).resolve().parent / "_gen"


def _ensure_generated_modules() -> None:
    """Generate Python gRPC modules into GEN_DIR if not present."""
    GEN_DIR.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(GEN_DIR))

    # Check a sentinel module to skip regeneration when present
    expected = [GEN_DIR / "watzup_pb2.py", GEN_DIR / "watzup_pb2_grpc.py", GEN_DIR / "common_pb2.py"]
    if all(p.exists() for p in expected):
        return

    try:
        import grpc_tools.protoc  # noqa: F401
    except Exception as e:
        raise RuntimeError(
            "grpc_tools.protoc not found. Please install with: pip install grpcio-tools"
        ) from e

    cmd = [
        sys.executable,
        "-m",
        "grpc_tools.protoc",
        f"-I{PROTO_DIR}",
        f"--python_out={GEN_DIR}",
        f"--grpc_python_out={GEN_DIR}",
        str(PROTO_DIR / "common.proto"),
        str(PROTO_DIR / "watzup.proto"),
    ]
    # Run protoc
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Failed to generate Python gRPC modules (code {proc.returncode}).\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )


_ensure_generated_modules()
# Import generated modules
common_pb2 = importlib.import_module("common_pb2")
watzup_pb2 = importlib.import_module("watzup_pb2")
watzup_pb2_grpc = importlib.import_module("watzup_pb2_grpc")


@dataclass
class ClientOptions:
    timeout_sec: float = 5.0
    max_retries: int = 3
    retry_backoff_base_ms: int = 200


class WatzDBClient:
    """Client for WatzDB via Watzup proxy service.

    Endpoints: list of Watzup gRPC addresses (host:port). The client will
    randomly choose one per request (simple load balancing and failover).
    """

    def __init__(self, endpoints: Iterable[str], options: Optional[ClientOptions] = None):
        eps = [e.strip() for e in endpoints if e and e.strip()]
        if not eps:
            raise ValueError("At least one Watzup endpoint must be provided")
        self._endpoints: List[str] = eps
        self._options = options or ClientOptions()
        self._channels = {
            ep: grpc.insecure_channel(ep) for ep in self._endpoints
        }
        self._stubs = {ep: watzup_pb2_grpc.WatzupProxyStub(ch) for ep, ch in self._channels.items()}

    def _pick(self) -> Tuple[str, "watzup_pb2_grpc.WatzupProxyStub"]:
        ep = random.choice(self._endpoints)
        return ep, self._stubs[ep]

    def _deadline(self) -> float:
        return time.time() + self._options.timeout_sec

    def _retry_loop(self, func):
        last_err = None
        for attempt in range(self._options.max_retries):
            ep, stub = self._pick()
            try:
                return func(stub, ep)
            except grpc.RpcError as e:
                last_err = e
                # Retry on UNAVAILABLE/DEADLINE_EXCEEDED for simple robustness
                if e.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                    sleep_ms = self._options.retry_backoff_base_ms * (2 ** attempt)
                    time.sleep(sleep_ms / 1000.0)
                    continue
                break
        if last_err:
            raise last_err
        raise RuntimeError("RPC failed without a captured error")

    # Basic operations
    def put(self, key: str, value: bytes) -> None:
        def _call(stub, _ep):
            req = common_pb2.PutRequest(
                key=key,
                value=common_pb2.Value(content=value, content_type=common_pb2.Value.TEXT)
            )
            resp = stub.Put(req, deadline=self._deadline())
            if resp.status.code != common_pb2.Status.OK:
                raise RuntimeError(f"Put failed: code={resp.status.code} msg={resp.status.message}")
            return None
        return self._retry_loop(_call)

    def get(self, key: str) -> Optional[bytes]:
        def _call(stub, _ep):
            req = common_pb2.GetRequest(key=key)
            resp = stub.Get(req, deadline=self._deadline())
            if resp.status.code == common_pb2.Status.NOT_FOUND:
                return None
            if resp.status.code != common_pb2.Status.OK:
                raise RuntimeError(f"Get failed: code={resp.status.code} msg={resp.status.message}")
            return bytes(resp.value.content)
        return self._retry_loop(_call)

    def delete(self, key: str) -> None:
        def _call(stub, _ep):
            req = common_pb2.DeleteRequest(key=key)
            resp = stub.Delete(req, deadline=self._deadline())
            if resp.status.code != common_pb2.Status.OK:
                raise RuntimeError(f"Delete failed: code={resp.status.code} msg={resp.status.message}")
            return None
        return self._retry_loop(_call)

    def write_batch(self, puts: List[Tuple[str, bytes]], deletes: Optional[List[str]] = None) -> None:
        deletes = deletes or []
        def _call(stub, _ep):
            def gen():
                # Streamed requests
                if puts:
                    kvs = [common_pb2.KeyValue(key=k, value=common_pb2.Value(content=v, content_type=common_pb2.Value.TEXT)) for k, v in puts]
                    yield common_pb2.WriteBatchRequest(puts=kvs)
                if deletes:
                    yield common_pb2.WriteBatchRequest(deletes=list(deletes))
            resp = stub.WriteBatch(gen(), deadline=self._deadline())
            if resp.status.code != common_pb2.Status.OK:
                raise RuntimeError(f"WriteBatch failed: code={resp.status.code} msg={resp.status.message}")
            return None
        return self._retry_loop(_call)

    def scan(self, start_key: str, end_key: str, limit: int = 100) -> List[Tuple[str, bytes]]:
        out: List[Tuple[str, bytes]] = []
        def _call(stub, _ep):
            req = common_pb2.ScanRequest(start_key=start_key, end_key=end_key, limit=limit)
            for resp in stub.Scan(req, deadline=self._deadline()):
                if resp.status.code != common_pb2.Status.OK:
                    raise RuntimeError(f"Scan failed: code={resp.status.code} msg={resp.status.message}")
                for kv in resp.kvs:
                    out.append((kv.key, bytes(kv.content)))
            return None
        self._retry_loop(_call)
        return out

from __future__ import annotations
import asyncio, struct, json, traceback
from typing import Callable, Awaitable, Dict, Any, Tuple

# Simple length-prefixed JSON over TCP.
# Message = {"method": str, "args": object}

HEADER = struct.Struct("!I")

class JSONRPCServer:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.handlers: Dict[str, Callable[[Any], Awaitable[Any]]] = {}
        self.server: asyncio.AbstractServer | None = None  # declare here!

    def method(self, name: str):
        def _wrap(fn):
            self.handlers[name] = fn
            return fn
        return _wrap

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while True:
                hdr = await reader.readexactly(4)
                (n,) = HEADER.unpack(hdr)
                data = await reader.readexactly(n)
                msg = json.loads(data.decode())
                print(f"[DEBUG srv:{self.port}] got {msg.get('method')}")

                method = msg.get("method")
                args = msg.get("args", {})

                if method not in self.handlers:
                    resp = {"error": f"unknown method {method}"}
                else:
                    try:
                        res = await self.handlers[method](args)
                        resp = {"result": res}
                    except Exception as e:
                        import traceback;
                        traceback.print_exc()
                        resp = {"error": f"{type(e).__name__}: {e}"}

                out = json.dumps(resp).encode()
                writer.write(HEADER.pack(len(out)) + out)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError):
            # This happens when the client disconnects. Ignore and close cleanly.
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def start(self):
        self.server = await asyncio.start_server(self._handle, self.host, self.port)
        asyncio.create_task(self.server.serve_forever())  # keeps handling requests
        return self.server


class JSONRPCClient:
    def __init__(self, host:str, port:int):
        self.host = host
        self.port = port
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.lock = asyncio.Lock()

    async def ensure_conn(self):
        if self.reader is None or self.writer is None:
            self.reader, self.writer = await asyncio.open_connection(self.host, self.port)

    async def call(self, method: str, args: Any, timeout: float = 3.0) -> Any:
        async with self.lock:
            try:
                await self.ensure_conn()
                out = json.dumps({"method": method, "args": args}).encode()
                self.writer.write(HEADER.pack(len(out)) + out)
                await self.writer.drain()

                # --- Wait for reply with graceful timeout handling ---
                hdr = await asyncio.wait_for(self.reader.readexactly(4), timeout=timeout)
                (n,) = HEADER.unpack(hdr)
                data = await asyncio.wait_for(self.reader.readexactly(n), timeout=timeout)
                resp = json.loads(data.decode())

                if "error" in resp and resp["error"]:
                    raise RuntimeError(resp["error"])
                return resp.get("result")

            except asyncio.TimeoutError:
                # benign: peer likely shutting down or idle at end of run
                print(f"[WARN] Timeout waiting for response in RPC '{method}' — peer inactive or closing.")
                return None

            except (ConnectionResetError, ConnectionRefusedError, BrokenPipeError):
                print(f"[WARN] Connection error during RPC '{method}' — peer disconnected.")
                return None

            except Exception as e:
                print(f"[ERROR] Unexpected RPC exception in '{method}': {e}")
                return None


# Peer directory
class Directory:
    def __init__(self, my_id:int, me:Tuple[str,int], peers:Dict[int,Tuple[str,int]]):
        self.my_id = my_id
        self.me = me
        self.peers = peers
        self.clients: Dict[int, JSONRPCClient] = {}

    def all_nodes(self):
        return {**self.peers, self.my_id: self.me}

    def list_peer_ids(self):
        return sorted(self.peers.keys())

    async def get_client(self, nid:int)->JSONRPCClient:
        if nid == self.my_id:
            raise ValueError("directory: asked for self")
        c = self.clients.get(nid)
        if c is None:
            host,port = self.peers[nid]
            c = JSONRPCClient(host, port)
            self.clients[nid] = c
        return c

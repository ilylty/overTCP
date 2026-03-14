import asyncio
import websockets
import sys
import struct
import socket
import logging
import time

try:
    sys.path.append(".")
    from mux_core import (
        SessionManager,
        CMD_OPEN,
        CMD_CLOSE,
        CMD_LISTEN,
        MAGIC,
        CMD_DATA,
    )
except ImportError:
    sys.stderr.write("Error: mux_core.py not found.\n")
    sys.exit(1)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [WS-SRV] %(message)s")
logger = logging.getLogger(__name__)


class WebSocketStream:
    """Adapts WebSocket to file-like interface for MuxProtocol"""

    def __init__(self, ws):
        self.ws = ws
        self.buffer = b""

    async def read(self, n):
        while len(self.buffer) < n:
            try:
                data = await self.ws.recv()
                if isinstance(data, str):
                    data = data.encode()
                self.buffer += data
            except websockets.exceptions.ConnectionClosed:
                return None

        chunk = self.buffer[:n]
        self.buffer = self.buffer[n:]
        return chunk

    async def write(self, data):
        try:
            await self.ws.send(data)
        except websockets.exceptions.ConnectionClosed:
            pass

    async def flush(self):
        pass


class AsyncSessionManager:
    """Async version of SessionManager for WebSocket compatibility"""

    def __init__(self, stream):
        self.stream = stream
        self.sessions = {}  # {cid: (reader, writer)} (using asyncio streams)
        self.running = True

    async def run_loop(self):
        logger.info("Starting Async Mux Loop")
        try:
            while self.running:
                # Read header
                header = await self.stream.read(9)
                if not header:
                    break

                magic, cid, cmd, length = struct.unpack("!2sIBH", header)
                if magic != MAGIC:
                    logger.error(f"Invalid magic: {magic}")
                    break

                data = b""
                if length > 0:
                    data = await self.stream.read(length)
                    if not data:
                        break

                if cmd == CMD_DATA:
                    await self.handle_data(cid, data)
                elif cmd == CMD_CLOSE:
                    await self.handle_close(cid)
                elif cmd == CMD_OPEN:
                    await self.handle_open(cid, data)
                elif cmd == CMD_LISTEN:
                    await self.handle_listen(data)

        except Exception as e:
            logger.error(f"Mux Loop Error: {e}")
        finally:
            self.running = False
            # Close all sessions
            for cid in list(self.sessions.keys()):
                await self.remove_session(cid)

    async def handle_data(self, cid, data):
        if cid in self.sessions:
            _, writer = self.sessions[cid]
            try:
                writer.write(data)
                await writer.drain()
            except:
                await self.remove_session(cid)
        else:
            # Send CLOSE back
            await self.send_packet(cid, CMD_CLOSE)

    async def handle_close(self, cid):
        await self.remove_session(cid)

    async def handle_open(self, cid, data):
        try:
            hlen = struct.unpack("!H", data[:2])[0]
            host = data[2 : 2 + hlen].decode()
            port = struct.unpack("!H", data[2 + hlen :])[0]

            logger.info(f"Opening connection to {host}:{port} (CID={cid})")
            reader, writer = await asyncio.open_connection(host, port)

            self.sessions[cid] = (reader, writer)
            asyncio.create_task(self._socket_reader(cid, reader))
        except Exception as e:
            logger.error(f"Connect failed: {e}")
            await self.send_packet(cid, CMD_CLOSE)

    async def handle_listen(self, data):
        port = struct.unpack("!H", data)[0]
        asyncio.create_task(self._start_listener(port))

    async def _start_listener(self, port):
        try:
            server = await asyncio.start_server(
                lambda r, w: self._accept_client(r, w, port), "0.0.0.0", port
            )
            logger.info(f"Listening on 0.0.0.0:{port}")
            async with server:
                await server.serve_forever()
        except Exception as e:
            logger.error(f"Listener failed: {e}")

    async def _accept_client(self, reader, writer, port):
        # Use odd numbers for server-initiated sessions.
        cid = self._allocate_cid(parity=1)

        logger.info(f"Accepted connection, CID={cid}")
        self.sessions[cid] = (reader, writer)

        # Send OPEN
        payload = struct.pack("!H", port)
        await self.send_packet(cid, CMD_OPEN, payload)

        await self._socket_reader(cid, reader)

    def _allocate_cid(self, parity=None):
        # AsyncSessionManager is single-threaded within the event loop, so a simple
        # monotonic counter is enough.
        if not hasattr(self, "_cid_counter"):
            self._cid_counter = (time.time_ns() & 0xFFFFFFFF) or 1

        for _ in range(1_000_000):
            self._cid_counter = (self._cid_counter + 1) & 0xFFFFFFFF
            cid = self._cid_counter or 1
            if cid == 0:
                continue
            if parity is not None:
                cid = (cid & ~1) | (1 if parity else 0)
                if cid == 0:
                    cid = 2 if parity == 0 else 1

            if cid not in self.sessions:
                return cid

        raise RuntimeError("Failed to allocate CID")

    async def _socket_reader(self, cid, reader):
        try:
            while self.running and cid in self.sessions:
                data = await reader.read(4096)
                if not data:
                    break
                await self.send_packet(cid, CMD_DATA, data)
        except:
            pass
        finally:
            await self.send_packet(cid, CMD_CLOSE)
            await self.remove_session(cid)

    async def remove_session(self, cid):
        if cid in self.sessions:
            _, writer = self.sessions.pop(cid)
            try:
                writer.close()
                await writer.wait_closed()
            except:
                pass

    async def send_packet(self, cid, cmd, data=b""):
        payload_len = len(data)
        header = struct.pack("!2sIBH", MAGIC, cid, cmd, payload_len)
        try:
            await self.stream.write(header)
            if payload_len > 0:
                await self.stream.write(data)
        except:
            pass


async def handler(websocket):
    logger.info("New WebSocket Connection")
    stream = WebSocketStream(websocket)
    manager = AsyncSessionManager(stream)
    await manager.run_loop()


async def main():
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    logger.info(f"Starting WS Server on port {args.port}")
    async with websockets.serve(handler, "0.0.0.0", args.port):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())

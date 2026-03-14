import asyncio
import threading
import logging
from .base import Transport

logger = logging.getLogger(__name__)

try:
    import websockets
    from websockets.sync.client import connect as ws_connect
except ImportError:
    websockets = None

class WebSocketTransport(Transport):
    def __init__(self, uri):
        self.uri = uri
        self.ws = None

    def connect(self):
        if not websockets:
            raise ImportError("websockets library not found. Install with 'pip install websockets'")
        
        logger.info(f"Connecting to WebSocket: {self.uri}")
        self.ws = ws_connect(self.uri)
        
        # We need to adapt the sync websocket client to file-like interface
        # websockets.sync.client.ClientConnection has recv() and send()
        # recv() returns str or bytes. send() takes str or bytes.
        
        return WSFileAdapter(self.ws), WSFileAdapter(self.ws)

    def close(self):
        if self.ws:
            try: self.ws.close()
            except: pass

class WSFileAdapter:
    def __init__(self, ws):
        self.ws = ws
        self.buffer = b""

    def read(self, n):
        # This is blocking read, which matches what MuxProtocol expects
        while len(self.buffer) < n:
            try:
                data = self.ws.recv()
                if isinstance(data, str):
                    data = data.encode()
                self.buffer += data
            except Exception: # ConnectionClosed
                return b""
        
        chunk = self.buffer[:n]
        self.buffer = self.buffer[n:]
        return chunk

    def write(self, data):
        self.ws.send(data)

    def flush(self):
        pass

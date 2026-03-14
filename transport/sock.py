import socket
import logging
from .base import Transport

logger = logging.getLogger(__name__)


class SocketTransport(Transport):
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.sock = None

    def connect(self):
        logger.info(f"Connecting to socket transport: {self.host}:{self.port}")
        # Use a short timeout for connect, then switch back to blocking.
        # A persistent timeout will break long-idle tunnels (raises socket.timeout).
        self.sock = socket.create_connection((self.host, self.port), timeout=10)
        try:
            self.sock.settimeout(None)
        except Exception:
            pass
        # Socket object acts as both reader and writer
        # We need to wrap it to be file-like or ensure MuxProtocol handles it
        # MuxProtocol in mux_core.py handles .recv() via try-except AttributeError
        f = self.sock.makefile("rwb", buffering=0)
        return f, f

    def close(self):
        if self.sock:
            try:
                self.sock.close()
            except:
                pass

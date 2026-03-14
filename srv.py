import socket
import sys
import struct
import threading
import logging

# Import common mux logic
try:
    from mux_core import SessionManager, CMD_OPEN, CMD_CLOSE, CMD_LISTEN
except ImportError:
    # Fallback for standalone mode if necessary, but we assume mux_core is present
    sys.stderr.write(
        "Error: mux_core.py not found. Please ensure it is in the same directory.\n"
    )
    sys.exit(1)

# Configure logging to stderr so it doesn't interfere with stdout data
logging.basicConfig(
    level=logging.INFO, stream=sys.stderr, format="%(asctime)s [SRV] %(message)s"
)
logger = logging.getLogger(__name__)


class ServerSessionManager(SessionManager):
    """Server-side implementation of the Mux Session Manager."""

    def handle_open(self, cid, data):
        """Handle incoming connection request (L Mode)."""
        # Payload: TargetHostLen(2) | TargetHost | TargetPort(2)
        try:
            hlen = struct.unpack("!H", data[:2])[0]
            host = data[2 : 2 + hlen].decode()
            port = struct.unpack("!H", data[2 + hlen :])[0]

            logger.info(f"Opening connection to {host}:{port} (CID={cid})")

            def _opener():
                return socket.create_connection((host, port), timeout=10)

            self.open_session_async(cid, _opener)
        except Exception as e:
            logger.error(f"Failed to connect to {host}:{port}: {e}")
            self.mux.send_packet(cid, CMD_CLOSE)

    def handle_listen(self, data):
        """Handle request to listen on a port (R Mode)."""
        # Payload: Port(2)
        port = struct.unpack("!H", data)[0]
        threading.Thread(target=self._start_listener, args=(port,), daemon=True).start()

    def _start_listener(self, port):
        """Internal method to start a listener socket."""
        try:
            server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind(("0.0.0.0", port))
            server.listen(100)
            logger.info(f"Listening on 0.0.0.0:{port}")

            while self.running:
                conn, addr = server.accept()

                # Allocate a new CID.
                # Use odd numbers for server-initiated sessions to avoid collision
                cid = self.allocate_cid(parity=1)

                logger.info(f"Accepted connection from {addr}, assigned CID={cid}")

                # Send OPEN to Client: Port(2)
                # This tells the client "Someone connected to your remote port X"
                payload = struct.pack("!H", port)
                self.mux.send_packet(cid, CMD_OPEN, payload)

                self.add_session(cid, conn)
        except Exception as e:
            logger.error(f"Listener error on {port}: {e}")


def run_server(reader, writer):
    """
    Entry point for running the server logic with arbitrary streams.
    reader: A file-like object with read(n) or recv(n) method.
    writer: A file-like object with write(data) and flush() method.
    """
    manager = ServerSessionManager(reader, writer)
    try:
        manager.run_loop()
    except KeyboardInterrupt:
        pass
    finally:
        manager.stop()


def main():
    # Default transport: Standard Input/Output
    # Use unbuffered binary streams
    reader = sys.stdin.buffer
    writer = sys.stdout.buffer

    logger.info("Starting srv.py with stdio transport")
    run_server(reader, writer)


if __name__ == "__main__":
    main()

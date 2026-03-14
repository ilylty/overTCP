import socket
import sys
import argparse
import logging
import threading
import struct

try:
    from mux_core import SessionManager

    # Import ServerSessionManager from stdio.py or reimplement it
    # Reimplementing to avoid complex dependencies, but better to share
    # Let's import from .stdio if possible, or duplicate the logic for clarity in this file
    # Duplicating small logic is safer here to keep files self-contained
    import struct
    from mux_core import CMD_OPEN, CMD_CLOSE, CMD_LISTEN
except ImportError:
    try:
        sys.path.append(".")
        from mux_core import SessionManager, CMD_OPEN, CMD_CLOSE, CMD_LISTEN
    except ImportError:
        sys.stderr.write("Error: mux_core.py not found.\n")
        sys.exit(1)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SOCK-SRV] %(message)s")
logger = logging.getLogger(__name__)


class ServerSessionManager(SessionManager):
    """Server-side implementation of the Mux Session Manager."""

    def handle_open(self, cid, data):
        # Payload: TargetHostLen(2) | TargetHost | TargetPort(2)
        try:
            if len(data) < 2:
                raise ValueError("OPEN payload too short")

            hlen = struct.unpack("!H", data[:2])[0]
            if len(data) < 2 + hlen + 2:
                raise ValueError("OPEN payload truncated")

            host = data[2 : 2 + hlen].decode()
            port = struct.unpack("!H", data[2 + hlen : 2 + hlen + 2])[0]
        except Exception as e:
            logger.error(f"Bad OPEN payload for CID={cid}: {e}")
            self.mux.send_packet(cid, CMD_CLOSE)
            return

        logger.info(f"Opening connection to {host}:{port} (CID={cid})")

        def _opener():
            return socket.create_connection((host, port), timeout=10)

        self.open_session_async(cid, _opener)

    def handle_listen(self, data):
        port = struct.unpack("!H", data)[0]
        threading.Thread(target=self._start_listener, args=(port,), daemon=True).start()

    def _start_listener(self, port):
        try:
            server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind(("0.0.0.0", port))
            server.listen(100)
            logger.info(f"Listening on 0.0.0.0:{port}")

            while self.running:
                conn, addr = server.accept()
                cid = self.allocate_cid(parity=1)

                logger.info(f"Accepted connection from {addr}, assigned CID={cid}")
                payload = struct.pack("!H", port)
                self.mux.send_packet(cid, CMD_OPEN, payload)
                self.add_session(cid, conn)
        except Exception as e:
            logger.error(f"Listener error on {port}: {e}")


def handle_client(conn, addr):
    logger.info(f"Accepted transport connection from {addr}")
    # Transport sockets must be blocking; otherwise idle periods will trigger
    # socket.timeout and tear down the mux loop.
    try:
        conn.settimeout(None)
    except Exception:
        pass
    # Wrap socket
    f = conn.makefile("rwb", buffering=0)
    manager = ServerSessionManager(f, f)
    try:
        manager.run_loop()
    except Exception as e:
        logger.error(f"Manager loop error: {e}")
    finally:
        manager.stop()
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Socket Transport Server")
    parser.add_argument(
        "--port", type=int, default=8888, help="Port to listen on (default: 8888)"
    )
    args = parser.parse_args()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", args.port))
    server.listen(5)
    logger.info(f"Socket transport server listening on 0.0.0.0:{args.port}")

    try:
        while True:
            conn, addr = server.accept()
            threading.Thread(
                target=handle_client, args=(conn, addr), daemon=True
            ).start()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

import struct
import threading
import logging
import socket
import time

# Configure logging
logger = logging.getLogger("mux_core")
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
    )

# Protocol Constants
MAGIC = b"\xbe\xef"
CMD_OPEN = 0
CMD_DATA = 1
CMD_CLOSE = 2
CMD_LISTEN = 255


class MuxProtocol:
    """Handles low-level packet framing and parsing."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.lock = threading.Lock()

    def send_packet(self, cid, cmd, data=b""):
        """Send a packet safely (thread-safe)."""
        payload_len = len(data)
        header = struct.pack("!2sIBH", MAGIC, cid, cmd, payload_len)
        with self.lock:
            try:
                self.writer.write(header)
                if payload_len > 0:
                    self.writer.write(data)
                self.writer.flush()
            except Exception as e:
                logger.error(f"Send error: {e}")
                raise

    def _read_exactly(self, n):
        data = b""
        while len(data) < n:
            try:
                chunk = self.reader.read(n - len(data))
            except AttributeError:
                # Handle cases where reader might be a socket directly
                chunk = self.reader.recv(n - len(data))
            except socket.timeout:
                # Transport should be blocking, but if a timeout slips through we
                # treat it as non-fatal and keep waiting for bytes.
                continue

            if not chunk:
                return None
            data += chunk
        return data

    def recv_packet(self):
        """Read one packet from stream. Returns (cid, cmd, data) or (None, None, None)."""
        try:
            header = self._read_exactly(9)  # 2+4+1+2
            if not header:
                return None, None, None

            magic, cid, cmd, length = struct.unpack("!2sIBH", header)
            if magic != MAGIC:
                logger.error(f"Invalid magic: {magic}")
                return None, None, None

            data = b""
            if length > 0:
                data = self._read_exactly(length)
                if not data:
                    logger.error(f"Recv EOF waiting for body (len={length})")
                    return None, None, None

            return cid, cmd, data
        except Exception as e:
            logger.error(f"Recv error: {e}")
            return None, None, None


class SessionManager:
    """Manages multiplexed sessions over a single transport connection."""

    def __init__(self, reader, writer):
        self.mux = MuxProtocol(reader, writer)
        self.sessions = {}  # {cid: socket}
        self.lock = threading.Lock()
        self.running = True

        # CID allocation + OPEN buffering.
        # - CID must be unique across concurrent sessions. time.time()*1000 is not safe under bursts.
        # - For OPEN, target connection establishment can be slow; we must not block the mux loop.
        # - DATA can arrive before OPEN finishes; buffer a limited amount per CID.
        self._cid_lock = threading.Lock()
        self._cid_counter = (time.time_ns() & 0xFFFFFFFF) or 1
        self._opening = set()  # CIDs currently being opened (no socket yet)
        self._prebuffer = {}  # {cid: [bytes, ...]} buffered mux->socket DATA
        self._prebuffer_bytes = {}  # {cid: int}
        self._max_prebuffer_bytes = 1024 * 1024  # 1 MiB per CID

    def allocate_cid(self, parity=None):
        """Allocate a CID that is not currently in use.

        parity:
          - None: any
          - 0: even
          - 1: odd
        """
        while self.running:
            with self._cid_lock:
                if parity is None:
                    self._cid_counter = (self._cid_counter + 1) & 0xFFFFFFFF
                    cid = self._cid_counter or 1
                else:
                    desired = 1 if parity else 0
                    # Step by 2 and keep the desired parity.
                    if (self._cid_counter & 1) != desired:
                        self._cid_counter = (self._cid_counter + 1) & 0xFFFFFFFF
                    cid = self._cid_counter or (1 if desired else 2)
                    self._cid_counter = (self._cid_counter + 2) & 0xFFFFFFFF

            # CID=0 reserved for control channel.
            if cid == 0:
                continue

            with self.lock:
                if cid not in self.sessions and cid not in self._opening:
                    return cid

        raise RuntimeError("SessionManager stopped")

    def _mark_opening(self, cid):
        with self.lock:
            self._opening.add(cid)
            self._prebuffer.setdefault(cid, [])
            self._prebuffer_bytes.setdefault(cid, 0)

    def _clear_opening(self, cid):
        with self.lock:
            self._opening.discard(cid)
            self._prebuffer.pop(cid, None)
            self._prebuffer_bytes.pop(cid, None)

    def _buffer_data(self, cid, data):
        with self.lock:
            if cid not in self._opening:
                return False
            cur = self._prebuffer_bytes.get(cid, 0)
            nxt = cur + len(data)
            if nxt > self._max_prebuffer_bytes:
                return False
            self._prebuffer[cid].append(data)
            self._prebuffer_bytes[cid] = nxt
            return True

    def _drain_buffer_to_socket(self, cid, sock):
        with self.lock:
            chunks = self._prebuffer.pop(cid, [])
            self._prebuffer_bytes.pop(cid, None)
            self._opening.discard(cid)

        for chunk in chunks:
            try:
                sock.sendall(chunk)
            except Exception:
                try:
                    sock.close()
                except Exception:
                    pass
                try:
                    self.mux.send_packet(cid, CMD_CLOSE)
                except Exception:
                    pass
                self.remove_session(cid)
                return

    def open_session_async(self, cid, opener_fn):
        """Open a target socket in the background, attach it to cid.

        opener_fn: () -> connected socket
        """
        self._mark_opening(cid)

        def _worker():
            sock = None
            try:
                sock = opener_fn()
                if not sock:
                    raise RuntimeError("opener_fn returned empty socket")

                # If a CLOSE arrived while connecting, abort.
                with self.lock:
                    still_opening = cid in self._opening
                if not still_opening:
                    try:
                        sock.close()
                    except Exception:
                        pass
                    return

                # Attach session then flush any buffered mux->socket data.
                self.add_session(cid, sock)
                self._drain_buffer_to_socket(cid, sock)
            except Exception as e:
                logger.error(f"OPEN failed for CID={cid}: {e}")
                self._clear_opening(cid)
                try:
                    self.mux.send_packet(cid, CMD_CLOSE)
                except Exception:
                    pass
                if sock:
                    try:
                        sock.close()
                    except Exception:
                        pass

        threading.Thread(target=_worker, daemon=True).start()

    def add_session(self, cid, sock):
        """Register a new session and start reading from its socket."""
        with self.lock:
            if cid in self.sessions:
                # Protocol-level collision. Preserve the existing session.
                try:
                    sock.close()
                except Exception:
                    pass
                try:
                    self.mux.send_packet(cid, CMD_CLOSE)
                except Exception:
                    pass
                return
            self.sessions[cid] = sock

        # Start a thread to read from socket and send to mux
        threading.Thread(
            target=self._socket_reader, args=(cid, sock), daemon=True
        ).start()

    def remove_session(self, cid):
        """Close and remove a session."""
        with self.lock:
            sock = self.sessions.pop(cid, None)
            if sock:
                try:
                    sock.close()
                except:
                    pass
        return sock

    def get_session(self, cid):
        with self.lock:
            return self.sessions.get(cid)

    def _socket_reader(self, cid, sock):
        """Read from real socket, send DATA to Mux."""
        try:
            while self.running:
                data = sock.recv(4096)
                if not data:
                    break
                self.mux.send_packet(cid, CMD_DATA, data)
        except Exception:
            pass
        finally:
            try:
                self.mux.send_packet(cid, CMD_CLOSE)
            except Exception:
                pass
            self.remove_session(cid)

    def run_loop(self):
        """Main loop: Read from Mux, dispatch to sockets or handlers."""
        logger.info("Starting Mux Loop")
        while self.running:
            cid, cmd, data = self.mux.recv_packet()
            if cid is None:
                logger.info("Mux input closed or error")
                self.running = False
                break

            if cmd == CMD_DATA:
                sock = self.get_session(cid)
                if sock:
                    try:
                        sock.sendall(data)
                    except Exception as e:
                        logger.error(f"[MuxInput] CID={cid} socket write error: {e}")
                else:
                    # Data may arrive before OPEN finishes.
                    if not self._buffer_data(cid, data):
                        self.mux.send_packet(cid, CMD_CLOSE)

            elif cmd == CMD_CLOSE:
                # Peer is closing this CID. Always remove local resources.
                self._clear_opening(cid)
                self.remove_session(cid)

            elif cmd == CMD_OPEN:
                self.handle_open(cid, data)

            elif cmd == CMD_LISTEN:
                self.handle_listen(data)

    def handle_open(self, cid, data):
        """Override to handle incoming connection requests."""
        logger.warning(f"Unhandled OPEN command for CID={cid}")
        self.mux.send_packet(cid, CMD_CLOSE)

    def handle_listen(self, data):
        """Override to handle listen requests."""
        logger.warning("Unhandled LISTEN command")

    def stop(self):
        self.running = False
        with self.lock:
            self._opening.clear()
            self._prebuffer.clear()
            self._prebuffer_bytes.clear()
            for sock in self.sessions.values():
                try:
                    sock.close()
                except:
                    pass
            self.sessions.clear()

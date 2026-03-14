import paramiko
import logging
from .base import Transport

logger = logging.getLogger(__name__)

JUMP_HOST, JUMP_PORT, JUMP_USER, JUMP_PASS = " ", 22, "  ", "  "
TARGET_HOST, TARGET_PORT, TARGET_USER, TARGET_PASS = "172.", 22, "  ", ""


class SSHTransport(Transport):
    def __init__(self, command):
        self.command = command
        self.client = None
        self.jump_client = None
        self.channel = None

    def connect(self):
        logger.info(f"Connecting to jump host {JUMP_HOST}:{JUMP_PORT}...")
        try:
            # 1. Connect to Jump Host
            self.jump_client = paramiko.SSHClient()
            self.jump_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            self.jump_client.connect(
                JUMP_HOST, JUMP_PORT, JUMP_USER, JUMP_PASS, timeout=10
            )

            # 2. Open Tunnel to Target Host
            logger.info(f"Opening tunnel to {TARGET_HOST}...")
            transport = self.jump_client.get_transport()
            chan = transport.open_channel(
                "direct-tcpip", (TARGET_HOST, TARGET_PORT), ("127.0.0.1", 0)
            )

            # 3. Connect to Target Host via Tunnel
            self.client = paramiko.SSHClient()
            self.client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            self.client.connect(
                TARGET_HOST,
                username=TARGET_USER,
                password=TARGET_PASS,
                sock=chan,
                timeout=10,
            )

            logger.info(f"Connected to target. Executing: {self.command}")

            # 4. Execute Remote Command
            self.channel = self.client.get_transport().open_session()
            self.channel.exec_command(self.command)

            # Keep the transport read side blocking; Paramiko channels can time out
            # if a timeout is configured elsewhere.
            try:
                self.channel.settimeout(None)
            except Exception:
                pass

            # 5. Return wrappers
            return SSHFileAdapter(self.channel), SSHFileAdapter(self.channel)

        except Exception as e:
            logger.error(f"SSH Connection failed: {e}")
            self.close()
            raise e

    def close(self):
        if self.channel:
            try:
                self.channel.close()
            except:
                pass
        if self.client:
            try:
                self.client.close()
            except:
                pass
        if self.jump_client:
            try:
                self.jump_client.close()
            except:
                pass


class SSHFileAdapter:
    def __init__(self, channel):
        self.channel = channel
        self.buffer = b""

    def read(self, n):
        # Blocking read until we get n bytes or EOF
        while len(self.buffer) < n:
            try:
                chunk = self.channel.recv(4096)
                if not chunk:  # EOF
                    break
                self.buffer += chunk
            except Exception:
                break

        chunk = self.buffer[:n]
        self.buffer = self.buffer[n:]
        return chunk

    def write(self, data):
        self.channel.sendall(data)

    def flush(self):
        pass

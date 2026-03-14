import subprocess
import logging
from .base import Transport

logger = logging.getLogger(__name__)

class SubprocessTransport(Transport):
    def __init__(self, command):
        self.command = command
        self.process = None

    def connect(self):
        logger.info(f"Starting subprocess transport: {self.command}")
        self.process = subprocess.Popen(
            self.command, 
            shell=True, 
            stdin=subprocess.PIPE, 
            stdout=subprocess.PIPE, 
            bufsize=0
        )
        return self.process.stdout, self.process.stdin

    def close(self):
        if self.process:
            try: self.process.terminate()
            except: pass

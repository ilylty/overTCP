class Transport:
    def connect(self):
        """Returns (reader, writer) tuple"""
        raise NotImplementedError

    def close(self):
        raise NotImplementedError

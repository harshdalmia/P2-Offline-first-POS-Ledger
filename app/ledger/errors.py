"""The one error type business logic raises for a request it refuses."""


class Rejected(Exception):
    """A request refused for a business reason; becomes an HTTP error with a stable code."""

    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status, self.code = status, code

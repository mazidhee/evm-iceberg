class RPCError(Exception):
    def __init__(self, code: int, message: str):
        self.code = code
        self.message = message
        super().__init__(f"RPC error [{code}]: {message}")


class RPCMethodNotFoundError(RPCError):
    def __init__(self, method: str):
        self.method = method
        super().__init__(code=-32601, message=f"Method not found: {method}")


class RPCRateLimitError(RPCError):
    def __init__(self, message: str):
        super().__init__(code=-32005, message=message)


class CircuitBreakerOpenError(Exception):
    def __init__(self, failures: int, reset_after: float):
        self.failures = failures
        self.reset_after = reset_after
        super().__init__(
            f"Circuit breaker OPEN after {failures} consecutive failures. "
            f"Resets in {reset_after:.0f}s"
        )


class BlockNotFoundError(Exception):
    def __init__(self, block_number: int):
        self.block_number = block_number
        super().__init__(f"Block {block_number} does not exist")


class ChainIdMismatchError(Exception):
    def __init__(self, expected: int, actual: int):
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"Chain ID mismatch: config says {expected}, node returned {actual}"
        )


class ValidationError(Exception):
    def __init__(self, block_number: int, field: str, detail: str):
        self.block_number = block_number
        self.field = field
        self.detail = detail
        super().__init__(
            f"Validation failed on block {block_number}, field '{field}': {detail}"
        )


class BrokerConnectionError(Exception):
    def __init__(self, service: str, detail: str):
        self.service = service
        self.detail = detail
        super().__init__(f"{service} connection failed: {detail}")

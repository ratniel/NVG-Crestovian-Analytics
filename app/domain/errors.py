class RequestLimitExceeded(Exception):
    """The investigation has used its provider-request allowance."""


class IdempotencyConflict(Exception):
    """A stored idempotency key has different content."""

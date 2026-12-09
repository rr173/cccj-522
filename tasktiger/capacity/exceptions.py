"""Exceptions raised by the cross-Redis capacity pool."""


class CapacityError(Exception):
    """Base class for capacity pool errors."""


class QuotaNotConfigured(CapacityError):
    """Raised when an inspection line has no configured quota."""


class QuotaExhausted(CapacityError):
    """
    Raised when no free slot is available for an inspection line.

    Existing (already accepted) materials keep their slots and continue to be
    processed; only new registrations are rejected until slots are released.
    """


class NoActiveBackend(CapacityError):
    """Raised when a registration is attempted without an active backend."""


class BackendNotFound(CapacityError):
    """Raised when an operation references an unregistered backend."""

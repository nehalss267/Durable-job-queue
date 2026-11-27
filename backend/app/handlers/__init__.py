"""Built-in job handlers. Importing this package registers all of them."""

from app.handlers import demo, partner, sleep
from app.handlers.registry import (
    HANDLERS,
    Handler,
    HandlerContext,
    PermanentJobError,
    TransientJobError,
    get_handler,
    register,
)

__all__ = [
    "HANDLERS",
    "Handler",
    "HandlerContext",
    "PermanentJobError",
    "TransientJobError",
    "demo",
    "get_handler",
    "partner",
    "register",
    "sleep",
]

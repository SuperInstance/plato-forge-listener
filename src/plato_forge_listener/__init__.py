"""Continuous fleet listener — event classification, framing pipeline, P0 compliance.
Part of the PLATO framework."""
from .listener import (
    EventFilter,
    EventSeverity,
    ForgeEvent,
    ForgeListener,
    ListenerConfig,
)

# The event type was historically exported as `TraceEvent`. The class in
# `listener.py` is `ForgeEvent`, so keep `TraceEvent` as an alias for
# backwards compatibility instead of importing a name that does not exist.
TraceEvent = ForgeEvent

__version__ = "0.1.0"
__all__ = [
    "EventFilter",
    "EventSeverity",
    "ForgeEvent",
    "ForgeListener",
    "ListenerConfig",
    "TraceEvent",
]

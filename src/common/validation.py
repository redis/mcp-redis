from typing import Annotated, Any, Optional

from pydantic import BeforeValidator, WithJsonSchema


def check_expiration(value: Optional[int], param: str) -> Optional[str]:
    """Return an error message if ``value`` is not a usable TTL, else None.

    The write tools call ``EXPIRE`` on the whole key after they write. Redis
    treats a non-positive timeout as "delete the key now", so a negative value
    would wipe the data the call just wrote, and everything that was already
    stored under that key, while the tool reports success. ``None`` and ``0``
    mean "no expiration" for these tools and pass.
    """
    if value is not None and value < 0:
        return (
            f"{param} must not be negative (got {value}): Redis would delete the "
            "whole key. Omit it, or use 0, for no expiration."
        )
    return None


def _number_to_text(value: Any) -> Any:
    """Turn a number into its text form and leave any other value as it is."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    return value


# A value that Redis stores as text, given as a string or as a number.
#
# The type has to be plain ``str``: for any other annotation FastMCP parses a
# string argument that happens to be valid JSON before the tool sees it, so
# '{"job": 1}', '[1, 2, 3]' or 'null' arrive as a dict, a list or None and are
# rejected. The validator keeps numbers working and the schema still tells
# clients that they may send one.
TextValue = Annotated[
    str,
    BeforeValidator(_number_to_text),
    WithJsonSchema(
        {"anyOf": [{"type": "string"}, {"type": "integer"}, {"type": "number"}]}
    ),
]

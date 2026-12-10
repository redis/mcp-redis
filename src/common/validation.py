from typing import Optional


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

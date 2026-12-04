"""Client authentication for the streamable-http transport.

FastMCP answers 401 itself. What it needs from the server is a `TokenVerifier`
that says whether a bearer token is good, which is what this module provides
for a single token shared between the server and its clients.
"""

import hmac
from typing import Optional

from mcp.server.auth.provider import AccessToken, TokenVerifier

# What an accepted request is attributed to. A shared token says nothing about
# who is calling, only that the caller holds it.
SHARED_CLIENT_ID = "shared"


class SharedTokenVerifier(TokenVerifier):
    """Accept the one configured token and nothing else."""

    def __init__(self, token: str):
        if not token:
            raise ValueError("The shared token must not be empty")
        self._token = token.encode()

    async def verify_token(self, token: str) -> Optional[AccessToken]:
        # compare_digest takes the same time whether or not the tokens match,
        # so the response time does not reveal how much of a guess was right.
        if not hmac.compare_digest(token.encode(), self._token):
            return None
        return AccessToken(token=token, client_id=SHARED_CLIENT_ID, scopes=[])

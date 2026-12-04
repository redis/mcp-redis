"""Client authentication for the streamable-http transport.

FastMCP answers 401 and 403 and serves the OAuth protected resource metadata
itself. What it needs from the server is a `TokenVerifier` that says whether a
bearer token is good. This module provides two: one for a single token shared
between the server and its clients, and one for JWTs from an identity provider.
"""

import asyncio
import hmac
import logging
from typing import Any, Optional

import aiohttp
import jwt
from jwt import PyJWKClient
from jwt.exceptions import PyJWKClientConnectionError
from mcp.server.auth.provider import AccessToken, TokenVerifier

_logger = logging.getLogger(__name__)


# What a request accepted by the shared token is attributed to. A shared token
# says nothing about who is calling, only that the caller holds it.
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


# Public key algorithms only. A shared-secret algorithm (HS256) must never be
# accepted here: the "secret" would be the issuer's public key.
ALLOWED_ALGORITHMS = (
    "RS256",
    "RS384",
    "RS512",
    "PS256",
    "PS384",
    "PS512",
    "ES256",
    "ES384",
    "ES512",
    "EdDSA",
)

DISCOVERY_PATH = "/.well-known/openid-configuration"
DISCOVERY_TIMEOUT_SECONDS = 10

# Claims that may carry the client the token was issued to, most specific first
CLIENT_ID_CLAIMS = ("azp", "client_id", "appid", "sub")


async def _fetch_json(url: str) -> Any:
    timeout = aiohttp.ClientTimeout(total=DISCOVERY_TIMEOUT_SECONDS)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url, allow_redirects=False) as response:
            response.raise_for_status()
            return await response.json(content_type=None)


def token_scopes(claims: dict) -> list[str]:
    """Return the scopes a token carries.

    `scope` is the standard claim (a space-separated string). Some issuers use
    `scp` instead, as a string (Microsoft Entra ID) or a list (Okta).
    """
    scopes: list[str] = []
    for claim in ("scope", "scp"):
        value = claims.get(claim)
        if isinstance(value, str):
            scopes.extend(value.split())
        elif isinstance(value, list):
            scopes.extend(str(scope) for scope in value)
    return scopes


class JWTTokenVerifier(TokenVerifier):
    """Verify JWT bearer tokens against the issuer's published signing keys.

    A token is accepted when it is signed by one of the issuer's keys, names
    the expected issuer and audience, and has not expired. The signing keys
    come from `jwks_url`, or from the issuer's OpenID Connect discovery
    document when no URL is given.
    """

    def __init__(self, issuer: str, audience: str, jwks_url: Optional[str] = None):
        self.issuer = issuer
        self.audience = audience
        self._jwks: Optional[PyJWKClient] = PyJWKClient(jwks_url) if jwks_url else None
        self._discovery_lock = asyncio.Lock()

    async def verify_token(self, token: str) -> Optional[AccessToken]:
        try:
            jwks = await self._jwks_client()
            # PyJWKClient fetches the keys with a blocking HTTP request
            claims = await asyncio.to_thread(self._decode, jwks, token)
        except PyJWKClientConnectionError as e:
            _logger.warning(
                "Could not fetch the signing keys of %s: %s", self.issuer, e
            )
            return None
        except jwt.PyJWTError as e:
            # The exception message can quote parts of the token, so only its
            # type is logged.
            _logger.info("Rejected a bearer token: %s", type(e).__name__)
            return None
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            _logger.warning(
                "Could not discover the signing keys of %s: %s", self.issuer, e
            )
            return None

        client_id = next(
            (str(claims[claim]) for claim in CLIENT_ID_CLAIMS if claims.get(claim)), ""
        )
        return AccessToken(
            token=token,
            client_id=client_id,
            scopes=token_scopes(claims),
            expires_at=claims["exp"],
            subject=claims.get("sub"),
            claims={"iss": claims["iss"]},
        )

    def _decode(self, jwks: PyJWKClient, token: str) -> dict:
        signing_key = jwks.get_signing_key_from_jwt(token)
        return jwt.decode(
            token,
            signing_key.key,
            algorithms=list(ALLOWED_ALGORITHMS),
            issuer=self.issuer,
            audience=self.audience,
            options={"require": ["exp", "iss", "aud"]},
        )

    async def _jwks_client(self) -> PyJWKClient:
        """Return the signing key client, looking up its URL on first use."""
        if self._jwks is None:
            async with self._discovery_lock:
                if self._jwks is None:
                    self._jwks = PyJWKClient(await self._discover_jwks_url())
        return self._jwks

    async def _discover_jwks_url(self) -> str:
        url = self.issuer.rstrip("/") + DISCOVERY_PATH
        metadata = await _fetch_json(url)
        if not isinstance(metadata, dict):
            raise ValueError(f"{url} did not return a JSON object")
        # OpenID Connect Discovery 1.0, section 4.3: the issuer in the document
        # must be the one it was fetched for.
        if metadata.get("issuer") != self.issuer:
            raise ValueError(
                f"{url} is for issuer {metadata.get('issuer')!r}, not {self.issuer!r}"
            )
        jwks_url = metadata.get("jwks_uri")
        if not isinstance(jwks_url, str) or not jwks_url:
            raise ValueError(f"{url} has no jwks_uri")
        return jwks_url

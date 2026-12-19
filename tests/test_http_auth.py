"""
Tests for the JWT validation of the streamable-http transport.

Tokens are signed with a key generated here, and the verifier is handed the
matching public key in place of the issuer's key endpoint, so everything short
of the HTTP fetch of the keys is exercised for real.
"""

import contextlib
import time
from unittest.mock import AsyncMock, patch

import aiohttp
import httpx
import jwt
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import RSAAlgorithm
from jwt.exceptions import PyJWKClientConnectionError
from mcp.server.fastmcp import FastMCP

from src.common.http_auth import (
    JWTTokenVerifier,
    _fetch_json,
    is_access_token,
    token_scopes,
)
from src.common.server import configure_http_jwt_auth

ISSUER = "https://issuer.example.com"
AUDIENCE = "api://redis-mcp"
JWKS_URL = "https://issuer.example.com/keys"
KID = "test-key"

FETCH_KEYS = "src.common.http_auth.PyJWKClient.fetch_data"
FETCH_DISCOVERY = "src.common.http_auth._fetch_json"

MCP_HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}

INITIALIZE_REQUEST = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-03-26",
        "capabilities": {},
        "clientInfo": {"name": "test-client", "version": "1.0.0"},
    },
}


@pytest.fixture(scope="module")
def signing_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(scope="module")
def other_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def issuer_keys(signing_key):
    """Serve the public half of `signing_key` as the issuer's key set."""
    jwk = RSAAlgorithm.to_jwk(signing_key.public_key(), as_dict=True)
    jwk.update(kid=KID, use="sig", alg="RS256")
    with patch(FETCH_KEYS, return_value={"keys": [jwk]}) as fetch:
        yield fetch


def make_token(key, algorithm="RS256", kid=KID, typ=None, **claims):
    """Sign a token that passes the check unless `claims` say otherwise.
    A claim set to None is left out."""
    payload = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "user-1",
        "azp": "client-1",
        "exp": int(time.time()) + 300,
        "scope": "redis.read redis.write",
    }
    payload.update(claims)
    payload = {name: value for name, value in payload.items() if value is not None}
    headers = {"kid": kid}
    if typ:
        headers["typ"] = typ
    return jwt.encode(payload, key, algorithm=algorithm, headers=headers)


def make_id_token(key, **claims):
    """Sign what a user's sign-in hands to the client: no scopes, no client."""
    return make_token(key, azp=None, scope=None, nonce="n-0S6_WzA2Mj", **claims)


class TestTokenScopes:
    def test_scope_claim(self):
        assert token_scopes({"scope": "a b"}) == ["a", "b"]

    def test_scp_claim_as_string(self):
        """Microsoft Entra ID."""
        assert token_scopes({"scp": "a b"}) == ["a", "b"]

    def test_scp_claim_as_list(self):
        """Okta."""
        assert token_scopes({"scp": ["a", "b"]}) == ["a", "b"]

    def test_roles_claim(self):
        """Microsoft Entra ID, for a caller without a signed-in user."""
        assert token_scopes({"roles": ["a", "b"]}) == ["a", "b"]

    def test_scopes_and_roles(self):
        assert token_scopes({"scp": "a", "roles": ["b"]}) == ["a", "b"]

    def test_no_scopes(self):
        assert token_scopes({}) == []

    def test_ignores_empty_and_non_string_list_entries(self):
        assert token_scopes({"scp": ["a", "", "  ", None], "roles": [123, "b"]}) == [
            "a",
            "b",
        ]


class TestIsAccessToken:
    @pytest.mark.parametrize("typ", ["at+jwt", "application/at+jwt", "AT+JWT"])
    def test_typed_access_token(self, typ):
        assert is_access_token({"typ": typ}, {"nonce": "n"})

    @pytest.mark.parametrize("claim", ["scope", "scp"])
    def test_token_with_scopes(self, claim):
        """Scopes outweigh a nonce, which some issuers copy into access tokens."""
        assert is_access_token({"typ": "JWT"}, {claim: "a", "nonce": "n"})

    def test_service_token(self):
        assert is_access_token({"typ": "JWT"}, {"roles": ["a"], "azp": "client-1"})

    @pytest.mark.parametrize("claim", ["nonce", "at_hash", "c_hash"])
    def test_id_token(self, claim):
        assert not is_access_token({"typ": "JWT"}, {"sub": "user-1", claim: "x"})

    def test_id_token_with_roles(self):
        assert not is_access_token({}, {"roles": ["a"], "nonce": "n"})

    @pytest.mark.parametrize(
        "scope_claims",
        [
            {"scope": ""},
            {"scope": "   "},
            {"scope": None},
            {"scp": []},
            {"scp": ["", "  "]},
            {"scp": [None]},
        ],
    )
    @pytest.mark.parametrize("id_claim", ["nonce", "at_hash", "c_hash"])
    def test_id_token_with_empty_scope_claim_is_rejected(self, scope_claims, id_claim):
        assert not is_access_token({"typ": "JWT"}, {**scope_claims, id_claim: "x"})


@pytest.mark.usefixtures("issuer_keys")
class TestJWTTokenVerifier:
    @pytest.fixture
    def verifier(self):
        return JWTTokenVerifier(ISSUER, AUDIENCE, jwks_url=JWKS_URL)

    async def test_accepts_valid_token(self, verifier, signing_key):
        token = make_token(signing_key)

        access = await verifier.verify_token(token)

        assert access is not None
        assert access.token == token
        assert access.client_id == "client-1"
        assert access.subject == "user-1"
        assert access.scopes == ["redis.read", "redis.write"]
        assert access.expires_at > time.time()
        assert access.claims == {"iss": ISSUER}

    async def test_client_id_falls_back_to_subject(self, verifier, signing_key):
        access = await verifier.verify_token(make_token(signing_key, azp=None))

        assert access.client_id == "user-1"

    @pytest.mark.parametrize(
        "claims",
        [
            {"aud": "api://something-else"},
            {"iss": "https://someone-else.example.com"},
            {"exp": int(time.time()) - 60},
            {"exp": None},
            {"aud": None},
            {"iss": None},
        ],
        ids=[
            "wrong audience",
            "wrong issuer",
            "expired",
            "no expiry",
            "no audience",
            "no issuer",
        ],
    )
    async def test_rejects_token_with_bad_claims(self, verifier, signing_key, claims):
        assert await verifier.verify_token(make_token(signing_key, **claims)) is None

    async def test_rejects_token_signed_by_another_key(self, verifier, other_key):
        assert await verifier.verify_token(make_token(other_key)) is None

    async def test_rejects_token_naming_an_unknown_key(self, verifier, signing_key):
        token = make_token(signing_key, kid="unknown-key")

        assert await verifier.verify_token(token) is None

    async def test_rejects_algorithm_of_another_key_type(self, verifier):
        ec_key = ec.generate_private_key(ec.SECP256R1())
        # make_token names the issuer's key, which is an RSA key
        token = make_token(ec_key, algorithm="ES256")

        assert await verifier.verify_token(token) is None

    async def test_rejects_shared_secret_algorithm(self, verifier):
        """HS256 must never be accepted alongside public keys."""
        token = make_token("a-shared-secret-of-sufficient-length", algorithm="HS256")

        assert await verifier.verify_token(token) is None

    async def test_rejects_unsigned_token(self, verifier):
        assert await verifier.verify_token(make_token(None, algorithm="none")) is None

    async def test_rejects_garbage(self, verifier):
        assert await verifier.verify_token("not-a-token") is None

    async def test_rejects_id_token(self, verifier, signing_key, caplog):
        token = make_id_token(signing_key, auth_time=int(time.time()))

        with caplog.at_level("INFO"):
            assert await verifier.verify_token(token) is None

        assert "Rejected a bearer token: it is an ID token" in caplog.text
        assert token not in caplog.text

    @pytest.mark.parametrize(
        "extra_claims",
        [
            {"scope": "", "nonce": "n-1"},
            {"scp": [], "at_hash": "h-1"},
        ],
        ids=["empty scope string", "empty scp list"],
    )
    async def test_rejects_id_token_with_empty_scopes(
        self, verifier, signing_key, extra_claims
    ):
        claims = {"azp": None, "scope": None, **extra_claims}
        token = make_token(signing_key, **claims)

        assert await verifier.verify_token(token) is None

    async def test_accepts_fractional_numeric_exp(self, verifier, signing_key):
        exp_float = int(time.time()) + 300.75
        token = make_token(signing_key, exp=exp_float)

        access = await verifier.verify_token(token)

        assert access is not None
        assert access.expires_at == int(exp_float)
        assert isinstance(access.expires_at, int)

    async def test_accepts_typed_access_token(self, verifier, signing_key):
        token = make_token(signing_key, typ="at+jwt", scope=None, nonce="n")

        assert await verifier.verify_token(token) is not None

    async def test_accepts_service_token(self, verifier, signing_key):
        """No user and no scopes, what the service may do is in its roles."""
        token = make_token(signing_key, scope=None, sub=None, roles=["redis.read"])

        access = await verifier.verify_token(token)

        assert access.client_id == "client-1"
        assert access.scopes == ["redis.read"]

    async def test_rejection_does_not_log_the_token(self, verifier, other_key, caplog):
        token = make_token(other_key)

        with caplog.at_level("DEBUG"):
            await verifier.verify_token(token)

        assert "Rejected a bearer token: InvalidSignatureError" in caplog.text
        assert token not in caplog.text

    async def test_rejects_when_keys_cannot_be_fetched(
        self, verifier, signing_key, issuer_keys, caplog
    ):
        issuer_keys.side_effect = PyJWKClientConnectionError("connection refused")

        assert await verifier.verify_token(make_token(signing_key)) is None
        assert "Could not fetch the signing keys" in caplog.text


@pytest.mark.usefixtures("issuer_keys")
class TestKeyDiscovery:
    """Without a key URL, it is taken from the issuer's discovery document."""

    async def test_discovers_key_url_once(self, signing_key):
        verifier = JWTTokenVerifier(ISSUER, AUDIENCE)
        metadata = {"issuer": ISSUER, "jwks_uri": JWKS_URL}

        with patch(FETCH_DISCOVERY, AsyncMock(return_value=metadata)) as fetch:
            assert await verifier.verify_token(make_token(signing_key)) is not None
            assert await verifier.verify_token(make_token(signing_key)) is not None

        fetch.assert_awaited_once_with(f"{ISSUER}/.well-known/openid-configuration")
        assert verifier._jwks.uri == JWKS_URL

    async def test_trailing_slash_on_issuer(self, signing_key):
        issuer = ISSUER + "/"
        verifier = JWTTokenVerifier(issuer, AUDIENCE)
        metadata = {"issuer": issuer, "jwks_uri": JWKS_URL}

        with patch(FETCH_DISCOVERY, AsyncMock(return_value=metadata)) as fetch:
            access = await verifier.verify_token(make_token(signing_key, iss=issuer))

        assert access is not None
        fetch.assert_awaited_once_with(f"{ISSUER}/.well-known/openid-configuration")

    @pytest.mark.parametrize(
        "metadata",
        [
            {"issuer": "https://someone-else.example.com", "jwks_uri": JWKS_URL},
            {"issuer": ISSUER},
            ["not", "an", "object"],
        ],
        ids=["another issuer", "no jwks_uri", "not an object"],
    )
    async def test_rejects_when_discovery_document_is_wrong(
        self, signing_key, metadata, caplog
    ):
        verifier = JWTTokenVerifier(ISSUER, AUDIENCE)

        with patch(FETCH_DISCOVERY, AsyncMock(return_value=metadata)):
            assert await verifier.verify_token(make_token(signing_key)) is None

        assert "Could not discover the signing keys" in caplog.text

    async def test_rejects_keys_served_over_plain_http(
        self, signing_key, issuer_keys, caplog
    ):
        verifier = JWTTokenVerifier(ISSUER, AUDIENCE)
        metadata = {"issuer": ISSUER, "jwks_uri": "http://issuer.example.com/keys"}

        with patch(FETCH_DISCOVERY, AsyncMock(return_value=metadata)):
            assert await verifier.verify_token(make_token(signing_key)) is None

        issuer_keys.assert_not_called()
        assert verifier._jwks is None
        assert "jwks_uri that is not https" in caplog.text

    async def test_accepts_keys_served_over_http_on_loopback(self, signing_key):
        verifier = JWTTokenVerifier(ISSUER, AUDIENCE)
        metadata = {"issuer": ISSUER, "jwks_uri": "http://127.0.0.1:8080/keys"}

        with patch(FETCH_DISCOVERY, AsyncMock(return_value=metadata)):
            assert await verifier.verify_token(make_token(signing_key)) is not None

    async def test_discovery_is_retried_after_a_failure(self, signing_key):
        verifier = JWTTokenVerifier(ISSUER, AUDIENCE)
        metadata = {"issuer": ISSUER, "jwks_uri": JWKS_URL}
        fetch = AsyncMock(side_effect=[aiohttp.ClientError("down"), metadata])

        with patch(FETCH_DISCOVERY, fetch):
            assert await verifier.verify_token(make_token(signing_key)) is None
            assert await verifier.verify_token(make_token(signing_key)) is not None


class TestFetchDiscoveryDocument:
    """The HTTP fetch itself, against a local server."""

    @pytest.fixture
    async def issuer_server(self):
        metadata = {"issuer": ISSUER, "jwks_uri": JWKS_URL}

        async def document(request):
            return web.json_response(metadata)

        async def moved(request):
            raise web.HTTPFound("/document")

        app = web.Application()
        app.router.add_get("/document", document)
        app.router.add_get("/moved", moved)
        async with TestServer(app) as server:
            yield server

    async def test_returns_the_document(self, issuer_server):
        document = await _fetch_json(str(issuer_server.make_url("/document")))

        assert document == {"issuer": ISSUER, "jwks_uri": JWKS_URL}

    async def test_error_status_raises(self, issuer_server):
        with pytest.raises(aiohttp.ClientResponseError):
            await _fetch_json(str(issuer_server.make_url("/missing")))

    async def test_redirect_is_not_followed(self, issuer_server):
        # The redirect's own body is read, and it is not a JSON document
        with pytest.raises(ValueError):
            await _fetch_json(str(issuer_server.make_url("/moved")))


def _auth_config(**overrides):
    config = {
        "issuer": ISSUER,
        "audience": AUDIENCE,
        "required_scopes": [],
        "jwks_url": JWKS_URL,
        "resource_url": None,
    }
    config.update(overrides)
    return config


@contextlib.asynccontextmanager
async def _client(server: FastMCP):
    """An HTTP client for the server's app, as a client on loopback would be."""
    app = server.streamable_http_app()
    async with server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8000",
            headers=MCP_HEADERS,
        ) as client:
            yield client


async def _initialize(server: FastMCP, token=None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with _client(server) as client:
        return await client.post("/mcp", json=INITIALIZE_REQUEST, headers=headers)


@pytest.mark.usefixtures("issuer_keys")
class TestBearerTokenEndpoint:
    """The check as a client meets it, through FastMCP's HTTP app."""

    async def test_request_without_token_is_unauthorized(self):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config())

        response = await _initialize(server)

        assert response.status_code == 401
        assert response.headers["www-authenticate"].startswith("Bearer ")

    async def test_request_with_bad_token_is_unauthorized(self, other_key):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config())

        response = await _initialize(server, make_token(other_key))

        assert response.status_code == 401
        assert 'error="invalid_token"' in response.headers["www-authenticate"]

    async def test_request_with_valid_token_is_served(self, signing_key):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config())

        response = await _initialize(server, make_token(signing_key))

        assert response.status_code == 200
        assert '"serverInfo"' in response.text

    async def test_token_without_required_scope_is_forbidden(self, signing_key):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config(required_scopes=["redis.admin"]))

        response = await _initialize(server, make_token(signing_key))

        assert response.status_code == 403
        assert 'error="insufficient_scope"' in response.headers["www-authenticate"]

    async def test_token_with_required_scope_is_served(self, signing_key):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config(required_scopes=["redis.write"]))

        response = await _initialize(server, make_token(signing_key))

        assert response.status_code == 200

    async def test_service_with_required_role_is_served(self, signing_key):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config(required_scopes=["redis.write"]))
        token = make_token(signing_key, scope=None, roles=["redis.write"])

        response = await _initialize(server, token)

        assert response.status_code == 200

    async def test_service_without_required_role_is_forbidden(self, signing_key):
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config(required_scopes=["redis.write"]))

        response = await _initialize(server, make_token(signing_key, scope=None))

        assert response.status_code == 403

    async def test_id_token_is_unauthorized(self, signing_key):
        """An ID token for a client whose ID is this server's audience."""
        server = FastMCP("test")
        configure_http_jwt_auth(server, _auth_config())

        response = await _initialize(server, make_id_token(signing_key))

        assert response.status_code == 401

    async def test_resource_url_is_advertised(self):
        """With a resource URL, clients are told where to get a token."""
        server = FastMCP("test")
        configure_http_jwt_auth(
            server,
            _auth_config(
                resource_url="https://redis-mcp.example.com/mcp",
                required_scopes=["redis.write"],
            ),
        )

        async with _client(server) as client:
            unauthorized = await client.post("/mcp", json=INITIALIZE_REQUEST)
            metadata = await client.get("/.well-known/oauth-protected-resource/mcp")

        assert unauthorized.status_code == 401
        assert (
            'resource_metadata="https://redis-mcp.example.com/.well-known/'
            'oauth-protected-resource/mcp"'
        ) in unauthorized.headers["www-authenticate"]
        assert metadata.status_code == 200
        assert metadata.json()["authorization_servers"] == [ISSUER + "/"]
        assert metadata.json()["scopes_supported"] == ["redis.write"]

    async def test_no_check_without_configuration(self):
        server = FastMCP("test")

        response = await _initialize(server)

        assert response.status_code == 200

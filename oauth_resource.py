"""OAuth 2.1 resource-server support for the streamable-HTTP transport.

Hand-rolled ASGI middleware (not FastMCP's ``AuthSettings``, which is
single-issuer) so one process can serve several Bigeye instances:

    /mcp/<instance>  ->  Bearer token validated against that instance's
                         /api/v1/oauth2/tokeninfo, then path rewritten to /mcp.

Plain ``/mcp`` with ``Authorization: apikey ...`` is untouched.
"""

import hashlib
import json
import os
import re
import sys
import time
from collections import OrderedDict
from typing import Dict, Optional, Tuple
from urllib.parse import urlsplit

import httpx
from starlette.responses import JSONResponse

from request_credentials import current_credentials
from tool_permissions import permissions_from_tokeninfo

MCP_SCOPE = "bigeye:mcp"
# Clients request the scope named in the 401 challenge, and datawatch only issues a refresh
# token when offline_access is requested. Without it, sessions end when the 1h access token
# expires. Hinted in the challenge only; never advertised in scopes_supported.
CHALLENGE_SCOPE = "bigeye:mcp offline_access"
TOKENINFO_PATH = "/api/v1/oauth2/tokeninfo"
CACHE_TTL_SECONDS = 60
# Rejections are remembered briefly so repeated bad tokens don't each cost a tokeninfo call.
NEGATIVE_CACHE_TTL_SECONDS = 30
CACHE_MAX_ENTRIES = 1024
TOKENINFO_TIMEOUT_SECONDS = 10.0

# Must stay in step with OAuth2BearerTokenService.TOKEN in datawatch.
_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{43}")
_MCP_PATH_RE = re.compile(r"^/mcp/(?P<instance>[A-Za-z0-9_-]+)/?$")
_METADATA_PREFIX = "/.well-known/oauth-protected-resource"
_METADATA_PATH_RE = re.compile(
    r"^" + re.escape(_METADATA_PREFIX) + r"/mcp/(?P<instance>[A-Za-z0-9_-]+)/?$"
)


_LOOPBACK_HOSTS = {"localhost", "127.0.0.1", "::1"}


def _is_allowed_instance_url(url: str) -> bool:
    """Bearer tokens are sent to these URLs, so they must be https.

    Plain http is allowed only for loopback hosts, for local development.
    """
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower()
        parts.port  # raises ValueError for a non-numeric or out-of-range port
    except ValueError:
        return False
    if not host or parts.username or parts.password:
        return False
    # The URL is joined with fixed API paths, so it must be a bare origin.
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        return False
    return parts.scheme == "https" or (parts.scheme == "http" and host in _LOOPBACK_HOSTS)


def load_instances() -> Dict[str, str]:
    """Instance map from BIGEYE_INSTANCES (JSON object name -> https base URL)."""
    default = {"app": "https://app.bigeye.com"}
    raw = os.environ.get("BIGEYE_INSTANCES", "")
    if not raw:
        return default
    # A bad value must not take down API-key-only deployments, which never use this map.
    try:
        data = json.loads(raw)
        parsed = {str(k): str(v).rstrip("/") for k, v in data.items()}
        if not parsed or not all(_is_allowed_instance_url(v) for v in parsed.values()):
            raise ValueError("instance URLs must be https (http only for localhost)")
        return parsed
    except (ValueError, AttributeError) as e:
        print(f"[oauth] ignoring invalid BIGEYE_INSTANCES ({type(e).__name__}); using default", file=sys.stderr)
        return default


def public_base_url() -> str:
    return os.environ.get("BIGEYE_MCP_PUBLIC_URL", "https://mcpgateway.bigeye.com").rstrip("/")


class TokenInfoUnavailable(Exception):
    """tokeninfo could not be reached or answered 5xx (a server-side problem)."""


class TokenInfoCache:
    """Small TTL cache keyed on a hash of (instance, token); never stores the token."""

    def __init__(self, ttl: float = CACHE_TTL_SECONDS, max_entries: int = CACHE_MAX_ENTRIES):
        self._ttl = ttl
        self._max = max_entries
        self._items: "OrderedDict[str, Tuple[float, dict]]" = OrderedDict()

    @staticmethod
    def key(instance: str, token: str) -> str:
        return hashlib.sha256(f"{instance}\0{token}".encode()).hexdigest()

    def get(self, key: str) -> Optional[dict]:
        hit = self._items.get(key)
        if hit is None:
            return None
        expires, info = hit
        if expires < time.monotonic():
            del self._items[key]
            return None
        return info

    def put(self, key: str, info: dict, ttl: Optional[float] = None) -> None:
        """Store ``info``; ``ttl`` overrides the cache default (used for rejections).

        Rejections share ``max_entries`` with valid results, so a flood of bad tokens can
        evict valid entries. That only costs those users an extra tokeninfo lookup.
        """
        self._items[key] = (time.monotonic() + (self._ttl if ttl is None else ttl), info)
        self._items.move_to_end(key)
        while len(self._items) > self._max:
            self._items.popitem(last=False)


async def fetch_tokeninfo(base_url: str, token: str) -> Optional[dict]:
    """Call tokeninfo on the instance the token was issued for (and only there).

    Returns the JSON body, or None if the instance says the token is bad (4xx).
    Raises TokenInfoUnavailable on network errors / 5xx.
    """
    try:
        async with httpx.AsyncClient(timeout=TOKENINFO_TIMEOUT_SECONDS) as client:
            resp = await client.get(
                f"{base_url}{TOKENINFO_PATH}",
                headers={"Authorization": f"Bearer {token}"},
            )
    except httpx.HTTPError as e:
        raise TokenInfoUnavailable() from e
    if resp.status_code >= 500:
        raise TokenInfoUnavailable()
    if resp.status_code != 200:
        return None
    try:
        body = resp.json()
    except ValueError:
        raise TokenInfoUnavailable()
    return body if isinstance(body, dict) else None


async def fetch_default_workspace(base_url: str, token: str) -> Optional[int]:
    """The user's stored default workspace (UserAuth.userPreferences.latestWorkspaceId).

    Read fresh on every request, not cached: the gateway runs several replicas, so a
    per-process cache would serve a stale default right after switch_workspace.
    Any failure yields None; the caller then falls back to the remaining rules.
    """
    try:
        async with httpx.AsyncClient(timeout=TOKENINFO_TIMEOUT_SECONDS) as client:
            resp = await client.get(
                f"{base_url}/auth", headers={"Authorization": f"Bearer {token}"}
            )
        if resp.status_code != 200:
            return None
        prefs = resp.json().get("userPreferences") or {}
        ws = prefs.get("latestWorkspaceId")
        return int(ws) if ws else None
    except (httpx.HTTPError, ValueError, AttributeError, TypeError):
        return None


def workspaces_from_tokeninfo(info: dict) -> list:
    out = []
    for w in info.get("workspaces") or []:
        try:
            out.append({"id": int(w["id"]), "name": str(w.get("name", ""))})
        except (KeyError, TypeError, ValueError):
            continue
    return out


def resolve_default_workspace(workspaces: list, preferred: Optional[int]) -> Optional[int]:
    """Stored default (if still accessible) -> the only workspace -> None."""
    ids = {w["id"] for w in workspaces}
    if preferred in ids:
        return preferred
    if len(ids) == 1:
        return next(iter(ids))
    return None


def _scopes(info: dict) -> set:
    scope = info.get("scope", info.get("scopes", ""))
    if isinstance(scope, str):
        return set(scope.split())
    if isinstance(scope, (list, tuple)):
        return {str(s) for s in scope}
    return set()


# Cached in place of a tokeninfo result for a rejected token. Holds no token data.
_REJECTED = {"active": False}


class OAuthResourceMiddleware:
    def __init__(self, app, instances=None, base_url=None, cache=None, fetcher=None, default_fetcher=None):
        self.app = app
        self.instances = instances if instances is not None else load_instances()
        self.base_url = (base_url if base_url is not None else public_base_url()).rstrip("/")
        self.cache = cache or TokenInfoCache()
        self.fetcher = fetcher or fetch_tokeninfo
        self.default_fetcher = default_fetcher or fetch_default_workspace

    def resource_url(self, instance: str) -> str:
        return f"{self.base_url}/mcp/{instance}"

    def metadata_url(self, instance: str) -> str:
        return f"{self.base_url}{_METADATA_PREFIX}/mcp/{instance}"

    def _challenge(self, instance: str, error: Optional[str] = None) -> str:
        parts = []
        if error:
            parts.append(f'error="{error}"')
        parts.append(f'scope="{CHALLENGE_SCOPE}"')
        parts.append(f'resource_metadata="{self.metadata_url(instance)}"')
        return "Bearer " + ", ".join(parts)

    async def _respond(self, scope, receive, send, status, message, headers=None):
        await JSONResponse({"error": message}, status_code=status, headers=headers)(
            scope, receive, send
        )

    async def _invalid_token(self, instance, scope, receive, send):
        await self._respond(
            scope, receive, send, 401, "invalid token",
            {"WWW-Authenticate": self._challenge(instance, "invalid_token")},
        )

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")

        m = _METADATA_PATH_RE.match(path)
        if m:
            await self._metadata(m.group("instance"), scope, receive, send)
            return

        m = _MCP_PATH_RE.match(path)
        if not m:
            await self.app(scope, receive, send)
            return
        await self._mcp(m.group("instance"), scope, receive, send)

    async def _metadata(self, instance, scope, receive, send):
        base = self.instances.get(instance)
        if base is None or scope.get("method") != "GET":
            await self._respond(scope, receive, send, 404, "not found")
            return
        await JSONResponse(
            {
                "resource": self.resource_url(instance),
                "authorization_servers": [base],
                "scopes_supported": [MCP_SCOPE],
                "bearer_methods_supported": ["header"],
            }
        )(scope, receive, send)

    async def _mcp(self, instance, scope, receive, send):
        base = self.instances.get(instance)
        if base is None:
            await self._respond(scope, receive, send, 404, "unknown instance")
            return

        auth = ""
        for k, v in scope.get("headers", []):
            if k.lower() == b"authorization":
                auth = v.decode("latin-1").strip()
                break
        scheme, _, token = auth.partition(" ")
        token = token.strip()
        if scheme.lower() != "bearer" or not token:
            await self._respond(
                scope, receive, send, 401, "authentication required",
                {"WWW-Authenticate": self._challenge(instance)},
            )
            return

        # A token of the wrong shape can't be valid; skip the cache and datawatch entirely.
        if not _TOKEN_RE.fullmatch(token):
            await self._invalid_token(instance, scope, receive, send)
            return

        key = self.cache.key(instance, token)
        info = self.cache.get(key)
        if info is None:
            try:
                info = await self.fetcher(base, token)
            except TokenInfoUnavailable:
                # A server problem, not a verdict on the token: don't cache, retry next time.
                await self._respond(
                    scope, receive, send, 503, "authorization service unavailable"
                )
                return
            if (
                not info
                or info.get("active") is not True
                or info.get("resource") != self.resource_url(instance)
            ):
                self.cache.put(key, _REJECTED, ttl=NEGATIVE_CACHE_TTL_SECONDS)
                await self._invalid_token(instance, scope, receive, send)
                return
            self.cache.put(key, info)
        elif info.get("active") is not True:
            # Cached rejection.
            await self._invalid_token(instance, scope, receive, send)
            return

        if MCP_SCOPE not in _scopes(info):
            await self._respond(
                scope, receive, send, 403, "insufficient scope",
                {"WWW-Authenticate": self._challenge(instance, "insufficient_scope")},
            )
            return

        # Tokens are user-scoped, so the workspace comes from the user's stored default.
        workspaces = workspaces_from_tokeninfo(info)
        preferred = await self.default_fetcher(base, token) if workspaces else None
        credentials = {
            "api_key": token,
            "workspace_id": resolve_default_workspace(workspaces, preferred),
            "workspaces": workspaces,
            "url": base,
            "auth_scheme": "bearer",
        }
        sub = info.get("sub")
        if isinstance(sub, (str, int)) and not isinstance(sub, bool) and str(sub).strip():
            credentials["user_id"] = str(sub).strip()
        permissions = permissions_from_tokeninfo(info)
        if permissions is not None:
            credentials["permissions"] = permissions
        ctx = current_credentials.set(credentials)
        # Rewrite so the single FastMCP app serves every instance. FastMCP routes
        # exactly "/mcp" with no redirect; clients drop Authorization on redirects.
        scope = dict(scope, path="/mcp", raw_path=b"/mcp")
        try:
            await self.app(scope, receive, send)
        finally:
            current_credentials.reset(ctx)

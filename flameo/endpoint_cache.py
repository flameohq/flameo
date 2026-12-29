"""Endpoint response caching + the in-process cache fallback.

Two related concerns live here:

1. ``@app.cache(ttl=..., headers=...)`` / ``@router.cache(...)``
   response caching. Cached routes are keyed on ``METHOD + originalUrl``
   (path + raw query string), plus a digest of any listed request header
   values. Only completed 2xx non-streamed responses that set no cookies
   are stored, and replay goes through the regular ``Response._send_body``
   funnel so session-finalize, content-length handling and per-request
   compression negotiation all keep working on the hit path. When the app
   is built with ``cache_key=...`` entries are encrypted with AES-256-GCM
   before being handed to the store.

2. ``MemoryCacheStore`` — the Redis-compatible subset handed to every
   handler/middleware that declares a ``cache`` parameter when no
   ``cache_config`` was given (and the internal store for cached
   endpoint entries). All JSON (de)serialization uses fastsimdjson.
"""

import base64
import hashlib
import hmac
import json
import os
import random
import time
import warnings
from collections import OrderedDict

import fastsimdjson

_EPCACHE_PREFIX = "flameo:epcache:"
_MEMORY_STORE_MAX = 1024
_CACHE_EXPIRY_JITTER_MS = 1000

_CACHE_WARNING = (
    "[flameo] Caching is disabled for HTTP methods other than GET and HEAD"
)


def _resolve_cache(host):
    """The cache object every handler/middleware ``cache`` slot receives.

    Prefers the Redis client created by ``init_cache_pool``; falls back
    to the app's in-process store when no ``cache_config`` was provided
    (or before the pool finished initializing).
    """
    c = host.CACHE
    return c if c is not None else host._memory_cache


class MemoryCacheStore:
    """Redis-compatible in-process cache (the no-cache_config fallback).

    Values are stored as given and returned as strings from ``get()``
    (bytes are decoded utf-8). ``ex`` is always seconds. ``nx=True``
    stores only when the key does not exist (or has expired). All JSON
    work goes through fastsimdjson.
    """

    __slots__ = ("_data",)

    def __init__(self):
        # key -> [expires_at_monotonic | None, value]
        self._data = OrderedDict()

    # ----- internals -------------------------------------------------

    def _live_slot(self, key):
        """Return the slot for ``key`` if present and unexpired, else
        None (purging it when expired)."""
        slot = self._data.get(key)
        if slot is None:
            return None
        exp = slot[0]
        if exp is not None and exp <= time.monotonic():
            del self._data[key]
            return None
        return slot

    def _evict_if_overflow(self):
        if len(self._data) <= _MEMORY_STORE_MAX:
            return
        now = time.monotonic()
        dead = [k for k, slot in self._data.items()
                if slot[0] is not None and slot[0] <= now]
        for k in dead:
            del self._data[k]
        while len(self._data) > _MEMORY_STORE_MAX:
            self._data.popitem(last=False)

    # ----- redis-compatible API --------------------------------------

    async def set(self, key, value, ex=None, nx=False):
        slot = self._live_slot(key)
        if slot is not None and nx:
            return None
        expires = (time.monotonic() + ex) if ex is not None else None
        self._data[key] = [expires, value]
        self._evict_if_overflow()
        return True

    async def get(self, key):
        slot = self._live_slot(key)
        if slot is None:
            return None
        v = slot[1]
        if isinstance(v, (bytes, bytearray)):
            return v.decode("utf-8", "replace")
        if isinstance(v, str):
            return v
        return str(v)

    async def exists(self, key):
        return self._live_slot(key) is not None

    async def set_json(self, key, value, ex=None, nx=False):
        return await self.set(key, fastsimdjson.dumpb(value), ex=ex, nx=nx)

    async def get_json(self, key):
        v = await self.get(key)
        if v is None:
            return None
        return fastsimdjson.loads(v)

    async def incr(self, key, amount=1):
        slot = self._live_slot(key)
        if slot is None:
            raise KeyError(
                f"[flameo] incr/decr: key {key!r} does not exist in cache"
            )
        raw = slot[1]
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", "replace")
        if isinstance(raw, float):
            raise ValueError(
                f"[flameo] incr/decr: value at {key!r} is not an integer"
            )
        if isinstance(raw, int):
            current = raw
        elif isinstance(raw, str):
            try:
                current = int(raw)
            except ValueError:
                raise ValueError(
                    f"[flameo] incr/decr: value at {key!r} is not an integer"
                ) from None
        else:
            raise ValueError(
                f"[flameo] incr/decr: value at {key!r} is not an integer"
            )
        new = current + amount
        slot[1] = str(new)
        return new

    async def decr(self, key, amount=1):
        return await self.incr(key, -amount)

    async def rate_limit_hit(self, key, window_ms):
        slot = self._live_slot(key)
        now = time.monotonic()
        if slot is None:
            expires = now + window_ms / 1000
            self._data[key] = [expires, "1"]
            self._evict_if_overflow()
            return 1, max(0, round((expires - time.monotonic()) * 1000))

        current = int(slot[1]) + 1
        slot[1] = str(current)
        return current, max(0, round((slot[0] - time.monotonic()) * 1000))


# ----------------------------------------------------------------------
# Redis client JSON helpers — bound onto OUR client instance only; the
# redis library classes are never modified.
# ----------------------------------------------------------------------

async def _redis_set_json(self, key, value, ex=None, nx=False):
    return await self.set(key, fastsimdjson.dumpb(value), ex=ex, nx=nx)


async def _redis_get_json(self, key):
    v = await self.get(key)
    return None if v is None else fastsimdjson.loads(v)


async def _redis_rate_limit_hit(self, key, window_ms):
    result = await self.eval(
        "local n = redis.call('INCR', KEYS[1]); "
        "if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]); end; "
        "return {n, redis.call('PTTL', KEYS[1])}",
        1,
        key,
        window_ms,
    )
    return int(result[0]), max(0, int(result[1]))


def bind_redis_json_helpers(client):
    """Attach ``set_json``/``get_json`` to the specific client instance
    created by ``init_cache_pool`` so every handler that takes a
    ``cache`` parameter gets them without touching the redis class."""
    import types
    client.set_json = types.MethodType(_redis_set_json, client)
    client.get_json = types.MethodType(_redis_get_json, client)
    client.rate_limit_hit = types.MethodType(_redis_rate_limit_hit, client)
    return client


# ----------------------------------------------------------------------
# Endpoint response caching
# ----------------------------------------------------------------------

class EndpointCacheSpec:
    """Per-decorator cache configuration.

    ``resolve`` hands back the pair of clients a cached dispatch needs:
    the one injected into handler/middleware ``cache`` slots and the one
    the response entries are stored in. With Redis configured both are
    the pool-backed client (captured here on first request and kept —
    handlers never re-initialize it); without a cache_config the handler
    slot gets the app's user-facing memory store while response entries
    live in a separate internal store so neither can evict the other.
    """

    __slots__ = ("ttl", "ex_redis", "_client", "headers")

    def __init__(self, ttl, headers=None):
        self.ttl = ttl
        self.ex_redis = max(1, int(ttl))
        self._client = None
        self.headers = tuple(headers) if headers else ()

    def resolve(self, host):
        c = host.CACHE
        if c is not None:
            # Keep the pool-backed client on the spec ("take the pool
            # and keep it"); re-resolves automatically if the app ever
            # re-creates it (shutdown -> init cycle).
            self._client = c
            return c, c
        return host._memory_cache, host._response_memory_cache

    def key_for(self, req, codec=None):
        if not self.headers:
            return f"{_EPCACHE_PREFIX}{req.method}:{req.originalUrl}"
        request_headers = getattr(req, "headers", None) or {}
        digest = (
            codec.header_digest(self.headers, request_headers)
            if codec is not None
            else _header_digest(self.headers, request_headers)
        )
        return f"{_EPCACHE_PREFIX}h:{digest}:{req.method}:{req.originalUrl}"


def warn_uncacheable_method(stacklevel=3):
    warnings.warn(_CACHE_WARNING, UserWarning, stacklevel=stacklevel)


def _header_digest(names, headers, key=None):
    pairs = []
    for name in names:
        value = headers.get(name) if headers else None
        if isinstance(value, (bytes, bytearray)):
            value = value.decode("latin-1")
        elif value is not None and not isinstance(value, str):
            value = str(value)
        pairs.append([name, value])
    canonical = json.dumps(
        pairs, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    if key is not None:
        return hmac.new(key, canonical, hashlib.sha256).hexdigest()
    return hashlib.sha256(canonical).hexdigest()


class CacheCodec:
    """Encrypts endpoint-cache entries and keys header-value digests."""

    __slots__ = ("_aes", "_header_key")

    _MAGIC = b"FEC1"
    _NONCE_LEN = 12

    def __init__(self, master_key):
        if isinstance(master_key, str):
            master = master_key.encode("utf-8")
        elif isinstance(master_key, (bytes, bytearray)):
            master = bytes(master_key)
        else:
            raise TypeError("[flameo] cache_key must be a string or bytes")
        try:
            from cryptography.hazmat.primitives import hashes
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
            from cryptography.hazmat.primitives.kdf.hkdf import HKDF
        except ImportError as exc:
            raise ImportError(
                "[flameo] cache_key requires the 'cryptography' package.\n"
                "Install it with:\n\n    pip install cryptography\n\n"
                "or: pip install 'flameo[cache]'"
            ) from exc
        salt = b"flameo-epcache-v1"
        entry_key = HKDF(
            algorithm=hashes.SHA256(), length=32, salt=salt,
            info=b"entry-aesgcm",
        ).derive(master)
        self._aes = AESGCM(entry_key)
        self._header_key = HKDF(
            algorithm=hashes.SHA256(), length=32, salt=salt,
            info=b"header-hmac",
        ).derive(master)

    def header_digest(self, names, headers):
        return _header_digest(names, headers, self._header_key)

    def encrypt(self, cache_key, plaintext):
        nonce = os.urandom(self._NONCE_LEN)
        ciphertext = self._aes.encrypt(
            nonce, plaintext, cache_key.encode("utf-8"),
        )
        token = self._MAGIC + nonce + ciphertext
        return base64.urlsafe_b64encode(token).decode("ascii")

    def decrypt(self, cache_key, payload):
        try:
            if isinstance(payload, (bytes, bytearray)):
                payload = payload.decode("ascii")
            if not isinstance(payload, str):
                return None
            raw = base64.b64decode(
                payload.encode("ascii"), altchars=b"-_", validate=True,
            )
            header_len = len(self._MAGIC) + self._NONCE_LEN
            if (
                len(raw) < header_len + 16
                or raw[:len(self._MAGIC)] != self._MAGIC
            ):
                return None
            nonce = raw[len(self._MAGIC):header_len]
            ciphertext = raw[header_len:]
            return self._aes.decrypt(
                nonce, ciphertext, cache_key.encode("utf-8"),
            )
        except Exception:
            return None


# ----- entry codec -----------------------------------------------------
# Canonical entry: (status:int, headers:list[tuple[str, str|list]],
#                   content_type:str, body:bytes)
# Redis payload: fastsimdjson {"s","h","ct","b":base64}. The memory store keeps
# the same encoded bytes (it is just a different backend for the blob).

def _encode_entry(entry):
    status, headers, ct, body = entry
    return fastsimdjson.dumpb({
        "s": status,
        "h": [[k, v] for k, v in headers],
        "ct": ct,
        "b": base64.b64encode(body).decode("ascii"),
    })


_MAX_REPLAY_HEADERS = 256
_MAX_REPLAY_HEADER_NAME = 256
_MAX_REPLAY_HEADER_VALUE = 65536
_MAX_REPLAY_BODY = 64 * 1024 * 1024


def _validate_replay_entry(entry):
    """Validate a decoded cache entry before any of its parts reach a response.

    Cache backends are a trust boundary: anyone able to write entries (e.g.
    an unauthenticated Redis) could otherwise inject CR/LF into header
    values, forge ``Set-Cookie``, or smuggle an unbounded body.
    """
    from .cycles import _validate_header_name, _validate_header_value

    try:
        status, headers, ct, body = entry
    except (TypeError, ValueError):
        return None
    if isinstance(status, bool) or not isinstance(status, int) or not (100 <= status <= 599):
        return None
    if isinstance(ct, (bytes, bytearray)):
        ct = ct.decode("latin-1")
    if not isinstance(ct, str) or len(ct) > _MAX_REPLAY_HEADER_VALUE:
        return None
    try:
        _validate_header_value(ct)
    except ValueError:
        return None
    if not isinstance(body, (bytes, bytearray)) or len(body) > _MAX_REPLAY_BODY:
        return None
    if not isinstance(headers, (list, tuple)) or len(headers) > _MAX_REPLAY_HEADERS:
        return None
    clean = []
    for pair in headers:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            return None
        k, v = pair
        if not isinstance(k, str) or len(k) > _MAX_REPLAY_HEADER_NAME:
            return None
        try:
            _validate_header_name(k)
        except ValueError:
            return None
        if k.lower() == "set-cookie":
            return None
        if isinstance(v, (list, tuple)):
            if len(v) > 64:
                return None
            values = []
            for item in v:
                if not isinstance(item, str) or len(item) > _MAX_REPLAY_HEADER_VALUE:
                    return None
                try:
                    _validate_header_value(item)
                except ValueError:
                    return None
                values.append(item)
            v = values
        elif isinstance(v, str):
            if len(v) > _MAX_REPLAY_HEADER_VALUE:
                return None
            try:
                _validate_header_value(v)
            except ValueError:
                return None
        else:
            return None
        clean.append((k, v))
    return (status, clean, ct, bytes(body))


def _decode_entry(payload):
    try:
        if isinstance(payload, (bytes, bytearray)):
            payload = payload.decode("utf-8")
        raw = fastsimdjson.loads(payload)
        if not isinstance(raw, dict):
            return None
        b64 = raw["b"]
        max_b64 = ((_MAX_REPLAY_BODY + 2) // 3) * 4 + 4
        if not isinstance(b64, str) or len(b64) > max_b64:
            return None
        body = base64.b64decode(b64, validate=True)
        if len(body) > _MAX_REPLAY_BODY:
            return None
        return _validate_replay_entry((
            raw["s"],
            raw["h"],
            raw["ct"],
            body,
        ))
    except Exception:
        return None


# ----- hit / miss machinery (shared by ASGI + RSGI dispatches) ---------

def _header_text(value):
    if isinstance(value, (bytes, bytearray)):
        return value.decode("latin-1")
    return str(value)


def _header_state_from_pairs(pairs):
    state = {}
    for key, value in pairs:
        name = _header_text(key).lower()
        if isinstance(value, list):
            values = tuple(_header_text(item) for item in value)
        else:
            values = (_header_text(value),)
        if name in state:
            state[name] = state[name] + values
        else:
            state[name] = values
    return state


def _snapshot_header_state(res):
    header_map = getattr(res, "_header_map", None)
    if hasattr(res, "_header_map"):
        if not header_map:
            return {}
        return _header_state_from_pairs(list(header_map.items()))
    hdr = getattr(res, "_hdr", None)
    if not hdr:
        return {}
    return _header_state_from_pairs(list(hdr))


def _filter_captured_headers(headers_pairs, snapshot):
    if not snapshot:
        return list(headers_pairs)
    filtered = []
    for key, value in headers_pairs:
        name = _header_text(key).lower()
        if isinstance(value, list):
            values = tuple(_header_text(item) for item in value)
        else:
            values = (_header_text(value),)
        if snapshot.get(name) == values:
            continue
        filtered.append((key, value))
    return filtered


async def _cache_get(client, key):
    try:
        return await client.get(key)
    except Exception:
        # A down/slow backend must never take the endpoint down —
        # degrade to a miss.
        return None


async def _replay_entry(res, entry):
    """Replay a cached response through the regular ``_send_body`` funnel.

    Merges the cached handler headers onto the current request's header
    state (keeping middleware headers set for this request), marks the
    hit, then lets ``_send_body`` re-apply session finalize,
    content-length and (per request) compression negotiation.
    Returns ``False`` if the entry fails validation (caller treats as miss).
    """
    entry = _validate_replay_entry(entry)
    if entry is None:
        return False
    status, headers, ct, body = entry
    ct_bytes = ct.encode("latin-1") if isinstance(ct, str) else ct
    if hasattr(res, "_header_map"):  # ASGI Response
        current = res._header_map
        if current is not None:
            hmap = dict(current)
        else:
            hmap = dict(getattr(res._app, "_base_header_map", None) or {})
        for k, v in headers:
            kb = k.encode("latin-1")
            if isinstance(v, list):
                hmap[kb] = [item.encode("latin-1") for item in v]
            else:
                hmap[kb] = v.encode("latin-1")
        res._header_map = hmap
    else:  # RSGIResponse (str-pair ``_hdr`` list)
        existing = list(res._hdr) if res._hdr else []
        stored = [(k, v) for k, v in headers]
        stored_keys = {str(k).lower() for k, _ in stored}
        merged = [
            (k, v) for k, v in existing if str(k).lower() not in stored_keys
        ]
        for k, v in stored:
            if isinstance(v, list):
                merged.extend((k, item) for item in v)
            else:
                merged.append((k, v))
        res._hdr = merged
    res.setHeader("X-Flameo-Cache", "HIT")
    await res._send_body(body, ct_bytes, status)
    return True


async def _maybe_store(spec, client, key, capture, res, codec=None):
    """Store the captured response if it qualifies (called after a clean
    handler completion). When ``codec`` is given the encoded entry is
    encrypted before it reaches the store."""
    if not capture or not res._sent:
        return
    if res._streamed or res._streaming:
        return
    status = capture.get("status")
    if status is None or not (200 <= status < 300):
        return
    headers = capture.get("headers")
    if headers is None:
        return
    if any(k.lower() == "set-cookie" for k, _v in headers):
        # Never cache responses that mint cookies — a session/CSRF
        # cookie baked for one client must not be replayed to others.
        return
    entry = (status, headers, capture["ct"], capture["body"])
    try:
        payload = _encode_entry(entry)
        if codec is not None:
            payload = codec.encrypt(key, payload)
    except Exception:
        return
    jitter_ms = random.randint(0, _CACHE_EXPIRY_JITTER_MS)
    try:
        if isinstance(client, MemoryCacheStore):
            await client.set(key, payload, ex=spec.ttl + jitter_ms / 1000)
        else:
            await client.set(
                key,
                payload,
                px=spec.ex_redis * 1000 + jitter_ms,
            )
    except Exception:
        pass


async def cached_invoke(spec, store, key, res, invoke, codec=None):
    """Cache lookup + capture around the raw handler invocation.

    ``invoke`` is a zero-arg async callable that runs the handler (with
    its injected slots already materialized). On a hit the handler never
    runs. Route middlewares have already run by the time this is called.
    When ``codec`` is given stored entries are expected to be encrypted
    tokens; anything that cannot be decrypted is treated as a miss.
    If the response was already ended by middleware there is nothing to
    look up or capture, so the handler is left untouched.
    """
    if getattr(res, "_sent", False):
        return None
    payload = await _cache_get(store, key)
    if payload is not None:
        if codec is not None:
            payload = codec.decrypt(key, payload)
        if payload is not None:
            entry = _decode_entry(payload)
            if entry is not None and await _replay_entry(res, entry):
                return None
    try:
        res.setHeader("X-Flameo-Cache", "MISS")
    except Exception:
        pass
    capture = {"pre_headers": _snapshot_header_state(res)}
    res._cache_capture__ = capture
    ok = False
    try:
        result = await invoke()
        ok = True
        return result
    finally:
        res._cache_capture__ = None
        if ok:
            await _maybe_store(spec, store, key, capture, res, codec=codec)

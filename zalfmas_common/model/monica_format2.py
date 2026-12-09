"""Requests to MONICA's servers in format 2 ("format": "monica/2"), with the
parameter sets by content hash.

A format 2 request is a dict with everything inline; `custom_id` comes back in
the reply as `customId`, `shared_id` is ZeroMQ's routing frame. A request may
give any parameter set - `parameters.*`, `site.soil_profile`, a crop's
`species`/`cultivar`/`residue`, a fertilizer - as {"sha256": hash} (with an
"override" if wanted) instead of in full, if the server has it: the server
keeps the sets it got in full by their hash, and answers a request with a hash
it doesn't have (any more) with an error and "unknown_hashes": [...] - then the
request goes again with those sets in full.

`SetsByHash` does that for one server (each server - each worker behind a
ZeroMQ proxy - has its own cache, so use one per server or connection):

    sets = SetsByHash()
    reply = sets.send(request, send)            # send: request dict -> reply dict
    reply = await sets.send_async(request, send_async)

The hash is the sha256 of the set's canonical dump - the same as MONICA's
(odin/monica/run/set_cache.odin, odin/tests/set_hash.py): object keys sorted,
", " between items, ": " after a key, integers as they are, other numbers as
"%.17g", strings with \\ \" \b \f \n \r \t escaped and the other characters
below 0x20 as \\u00xx, everything else as it is (UTF-8).

Today's env ("type": "Env", monica_io.create_env_json_from_json_config) still
works with the servers (converted there, possibly deprecated: --old-env);
`monica-run --resolved request.json env.json` turns a saved env into a format 2
request.
"""

from __future__ import annotations

import copy
import hashlib
import math
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

FORMAT2 = "monica/2"

_ESCAPES = {"\\": "\\\\", '"': '\\"', "\b": "\\b", "\f": "\\f", "\n": "\\n", "\r": "\\r", "\t": "\\t"}


def _string(s: str) -> str:
    out = ['"']
    for ch in s:
        if ch in _ESCAPES:
            out.append(_ESCAPES[ch])
        elif ord(ch) < 0x20:
            out.append(f"\\u{ord(ch):04x}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def canonical_dump(v: Any) -> str:
    """A JSON value as MONICA's servers dump it to hash it."""
    if v is None:
        return "null"
    if v is True:
        return "true"
    if v is False:
        return "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return f"{v:.17g}" if math.isfinite(v) else "null"
    if isinstance(v, str):
        return _string(v)
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(canonical_dump(x) for x in v) + "]"
    if isinstance(v, dict):
        keys = sorted(v, key=lambda k: k.encode("utf-8"))
        return "{" + ", ".join(_string(k) + ": " + canonical_dump(v[k]) for k in keys) + "}"
    msg = f"not JSON: {v!r}"
    raise TypeError(msg)


def set_hash(v: Any) -> str:
    """A parameter set's (or a list of them) hash: the sha256 of its canonical dump."""
    return hashlib.sha256(canonical_dump(v).encode("utf-8")).hexdigest()


_PARAMETERS = (
    "simulation",
    "crop_module",
    "environment",
    "soil_moisture",
    "soil_organic",
    "soil_temperature",
    "soil_transport",
)
_CROP_PARTS = ("species", "cultivar", "residue")


def _crop_slots(crop: Any) -> Iterator[tuple[dict, str]]:
    if isinstance(crop, dict):
        for k in _CROP_PARTS:
            yield crop, k
        if isinstance(crop.get("perennial_phase"), dict):
            for k in ("species", "cultivar"):
                yield crop["perennial_phase"], k


def set_slots(doc: dict) -> Iterator[tuple[dict, str]]:
    """(container, key) of each place a format 2 request has a parameter set:
    the parameters, the soil profile, the crops' parts (library and inline),
    the fertilizers (library and inline)."""
    if isinstance(doc.get("parameters"), dict):
        for k in _PARAMETERS:
            yield doc["parameters"], k
    if isinstance(doc.get("site"), dict):
        yield doc["site"], "soil_profile"
    lib = doc.get("library") if isinstance(doc.get("library"), dict) else {}
    for crop in (lib.get("crops") or {}).values():
        yield from _crop_slots(crop)
    for k in ("mineral_fertilizers", "organic_fertilizers"):
        for id_ in lib.get(k) or {}:
            yield lib[k], id_
    rotations = [doc.get("rotation") or []] + [r.get("rotation") or [] for r in doc.get("rotations") or []]
    for rot in rotations:
        for cm in rot:
            for ws in cm.get("worksteps") or []:
                yield from _crop_slots(ws.get("crop"))
                if "fertilizer" in ws:
                    yield ws, "fertilizer"


def _is_full(v: Any) -> bool:
    return isinstance(v, list) or (isinstance(v, dict) and "include" not in v and "sha256" not in v)


def by_hash(doc: dict, server_has: set[str]) -> dict[str, Any]:
    """Replaces in doc (changed in place) every set whose hash is in
    server_has by {"sha256": hash}. Returns {hash: set} of the request's sets
    in full."""
    sets: dict[str, Any] = {}
    for container, key in list(set_slots(doc)):
        v = container.get(key)
        if not _is_full(v):
            continue
        h = set_hash(v)
        sets[h] = v
        if h in server_has:
            container[key] = {"sha256": h}
    return sets


def resend(doc: dict, sets: dict[str, Any], unknown: set[str]) -> bool:
    """Puts the sets of the unknown hashes back in full (doc changed in
    place). False: one can't be - not one of sets, or one with an "override"
    the caller wrote (the override is applied by the server)."""
    ok = True
    for container, key in list(set_slots(doc)):
        v = container.get(key)
        if isinstance(v, dict) and v.get("sha256") in unknown:
            if v["sha256"] not in sets or "override" in v:
                ok = False
                continue
            container[key] = sets[v["sha256"]]
    return ok


def unknown_hashes(reply: dict) -> set[str]:
    return set(reply.get("unknown_hashes") or [])


class SetsByHash:
    """The parameter sets one server has: sends them by hash, and again in
    full when the server doesn't have them (any more)."""

    def __init__(self) -> None:
        self.server_has: set[str] = set()

    def prepare(self, request: dict) -> tuple[dict, dict[str, Any]]:
        """The request to send (a copy, the sets the server has by hash) and
        its sets by hash."""
        req = copy.deepcopy(request)
        return req, by_hash(req, self.server_has)

    def learn(self, req: dict, sets: dict[str, Any], reply: dict) -> dict | None:
        """After a reply: the request to send again (the unknown sets in full),
        or None - done."""
        unknown = unknown_hashes(reply)
        if not unknown:
            # the server has seen every set of the request now
            self.server_has.update(sets)
            return None
        # those sent in full the server has now, even though it didn't run
        self.server_has.update(set(sets) - unknown)
        self.server_has.difference_update(unknown)
        if not resend(req, sets, unknown):
            return None
        return req

    def send(self, request: dict, send: Callable[[dict], dict]) -> dict:
        req, sets = self.prepare(request)
        reply = send(req)
        again = self.learn(req, sets, reply)
        if again is None:
            return reply
        reply = send(again)
        self.learn(again, sets, reply)
        return reply

    async def send_async(self, request: dict, send: Callable[[dict], Awaitable[dict]]) -> dict:
        req, sets = self.prepare(request)
        reply = await send(req)
        again = self.learn(req, sets, reply)
        if again is None:
            return reply
        reply = await send(again)
        self.learn(again, sets, reply)
        return reply

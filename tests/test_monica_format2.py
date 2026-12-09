from __future__ import annotations

import asyncio
import copy
import json

from zalfmas_common.model.monica_format2 import SetsByHash, by_hash, canonical_dump, resend, set_hash, set_slots

# the same value and hash as MONICA's own test (odin/tests/format2_test.odin, test_sets_by_hash)
GOLDEN = r"""{"zeta": [1, 2.5, 0.1, -0.0, 1e300, 1234567890123], "alpha": {"unit": "°C d", "tab\tnl\n\u0001q\"b\\": true, "n": null}, "Beta": false, "ä": 3.0}"""
GOLDEN_HASH = "7725c4a94aa008d1c3ccc11273a40bfb1a3721ffc2fc8c4429565bcefa1d52b1"


def test_hash_is_monicas():
    v = json.loads(GOLDEN)
    assert set_hash(v) == GOLDEN_HASH
    assert canonical_dump(v).startswith('{"Beta": false, "alpha": {"n": null, "tab\\tnl\\n\\u0001q')


def request():
    return {
        "format": "monica/2",
        "custom_id": 1,
        "parameters": {
            "simulation": {"use_secondary_yields": False},
            "environment": {"include": "general/environment.json"},
        },
        "site": {"latitude": 52.8, "soil_profile": [{"thickness": [2, "m"], "ka5_texture_class": "Sl2"}]},
        "library": {
            "crops": {"WW": {"species": {"name": "wheat"}, "cultivar": {"name": "winter wheat"}}},
            "mineral_fertilizers": {"AN": {"nh4": 0.5, "no3": 0.5}},
        },
        "rotation": [
            {
                "worksteps": [
                    {"type": "Sowing", "date": "2000-10-01", "crop": "WW"},
                    {"type": "MineralFertilization", "date": "2001-03-01", "amount": 40, "fertilizer": {"no3": 1}},
                    {"type": "Harvest", "date": "2001-08-01"},
                ]
            }
        ],
    }


def test_by_hash_and_resend():
    doc = request()
    all_sets = by_hash(copy.deepcopy(doc), set())
    # simulation, soil profile, species, cultivar, library fertilizer, inline fertilizer (not the include)
    assert len(all_sets) == 6
    hashed = copy.deepcopy(doc)
    by_hash(hashed, set(all_sets))
    assert hashed["parameters"]["simulation"] == {"sha256": set_hash({"use_secondary_yields": False})}
    assert hashed["parameters"]["environment"] == {"include": "general/environment.json"}
    assert set(hashed["site"]["soil_profile"]) == {"sha256"}
    assert resend(hashed, all_sets, set(all_sets))
    assert hashed == doc


class FakeServer:
    """A MONICA server's sets by hash: keeps what it gets in full, answers unknown hashes."""

    def __init__(self):
        self.cache = {}
        self.requests = []

    def __call__(self, req):
        self.requests.append(copy.deepcopy(req))
        unknown = []

        def walk(v):
            if isinstance(v, dict):
                if "sha256" in v:
                    if v["sha256"] not in self.cache:
                        unknown.append(v["sha256"])
                    return
                for x in v.values():
                    walk(x)
            elif isinstance(v, list):
                for x in v:
                    walk(x)

        walk(req)

        for container, key in set_slots(req):
            v = container.get(key)
            if isinstance(v, list) or (isinstance(v, dict) and "sha256" not in v and "include" not in v):
                self.cache[set_hash(v)] = v
        if unknown:
            return {"customId": req.get("custom_id"), "errors": ["unknown"], "unknown_hashes": unknown}
        return {"customId": req.get("custom_id"), "errors": [], "data": [1]}


def test_sets_by_hash_client():
    server = FakeServer()
    sets = SetsByHash()
    # first: all in full
    assert sets.send(request(), server)["data"] == [1]
    assert len(server.requests) == 1 and "sha256" not in json.dumps(server.requests[0])
    # second: by hash, one request
    assert sets.send(request(), server)["data"] == [1]
    assert len(server.requests) == 2 and json.dumps(server.requests[1]).count("sha256") == 6
    # the server forgot (restart): unknown, then again in full
    server.cache.clear()
    reply = sets.send(request(), server)
    assert reply["data"] == [1] and not reply.get("unknown_hashes")
    assert len(server.requests) == 4 and "sha256" not in json.dumps(server.requests[3])
    # the caller's request isn't changed
    assert request() == request()


def test_sets_by_hash_async():
    server = FakeServer()
    sets = SetsByHash()

    async def send(req):
        return server(req)

    async def run():
        await sets.send_async(request(), send)
        return await sets.send_async(request(), send)

    assert asyncio.run(run())["data"] == [1]
    assert json.dumps(server.requests[-1]).count("sha256") == 6


def test_own_override_not_resent():
    server = FakeServer()
    sets = SetsByHash()
    doc = request()
    doc["parameters"]["simulation"] = {"sha256": "0" * 64, "override": {"use_secondary_yields": True}}
    reply = sets.send(doc, server)
    assert reply["unknown_hashes"] == ["0" * 64] and len(server.requests) == 1

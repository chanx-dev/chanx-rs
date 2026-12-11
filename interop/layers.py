"""Exchange messages between the Rust Redis layers (pub/sub and queue) and the Python ones, both ways."""

import asyncio
import itertools
import json
import os
import sys
import uuid
from typing import Any

from channels_redis.core import RedisChannelLayer as ChannelsRedisQueue
from channels_redis.pubsub import RedisPubSubChannelLayer as ChannelsRedisPubSub
from fast_channels.layers.redis import RedisChannelLayer as FastChannelsQueue
from fast_channels.layers.redis import RedisPubSubChannelLayer as FastChannelsPubSub

PEER = sys.argv[1]  # path to the layerpeer binary (cargo build -p chanx-example-layerpeer)
_hosts = os.environ.get("CHANX_RS_REDIS", "redis://localhost:6395,redis://localhost:6396").split(",")
SHARD_1, SHARD_2 = _hosts[0], _hosts[1]
PREFIX = "chanxrs"

IMPLS = {"fast_channels": FastChannelsPubSub, "channels_redis": ChannelsRedisPubSub}
QUEUE_IMPLS = {"fast_channels": FastChannelsQueue, "channels_redis": ChannelsRedisQueue}

# The three dicts chanx puts on the layer, with value types that must survive.
MESSAGES: list[dict[str, Any]] = [
    {
        "type": "handle_topic_event",
        "topic": "room:lobby",
        "seq": 7,
        "event_data": {
            "action": "room_event",
            "payload": {
                "body": "héllo ✓ 🎉",
                "ratio": 1.5,
                "whole_float": 2.0,
                "ok": True,
                "none": None,
                "nested": [1, "a", [2, {"deep": False}]],
                "big": 2**40,
                "negative": -3,
            },
        },
    },
    {"type": "handle_topic_event", "topic": "room:lobby", "seq": None, "event_data": {"action": "x", "payload": None}},
    {
        "type": "handle_group_message",
        "message": {"action": "chat_notification", "payload": {"room": "lobby", "message": "hi"}},
        "exclude_current": True,
        "from_channel": "chanxrsspecific.abc",
    },
    {"type": "handle_channel_event", "event_data": {"action": "announcement_event", "payload": {"text": "x"}}},
]


def typed(v: Any) -> Any:
    """Render a value so ints and floats stay distinguishable in JSON (mirrors layerpeer)."""
    if isinstance(v, dict):
        return {k: typed(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [typed(x) for x in v]
    if isinstance(v, float):
        return {"$f": v}
    return v


async def peer(args: list[str]) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        PEER, *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )


def peer_args(kind: str, hosts: list[str], fmt: str, keys: list[str] | None) -> list[str]:
    args = ["-hosts", ",".join(hosts), "-prefix", PREFIX, "-format", fmt, "-keys", ",".join(keys or [])]
    return args if kind == "pubsub" else ["-layer", kind, *args]


def layer(kind: str, impl: str, hosts: list[str], fmt: str, keys: list[str] | None) -> Any:
    impls = IMPLS if kind == "pubsub" else QUEUE_IMPLS
    return impls[impl](hosts=hosts, prefix=PREFIX, serializer_format=fmt, symmetric_encryption_keys=keys)


async def python_to_rust(kind: str, impl: str, hosts: list[str], fmt: str, py_keys: list[str] | None, rs_keys: list[str] | None) -> list[str]:
    """Python group_sends and sends; the Rust layer receives."""
    group = f"g{uuid.uuid4().hex[:12]}"
    proc = await peer([*peer_args(kind, hosts, fmt, rs_keys), "-mode", "recv", "-group", group, "-n", str(2 * len(MESSAGES))])
    assert proc.stdout
    ready = (await asyncio.wait_for(proc.stdout.readline(), 5)).decode().split()
    rs_channel = ready[1]
    py = layer(kind, impl, hosts, fmt, py_keys)
    for msg in MESSAGES:
        await py.group_send(group, msg)
        await py.send(rs_channel, msg)
    # The group and the channel can live on different shards, so only the order within
    # each of the two streams is guaranteed, not how they interleave.
    streams = [0, 0]
    problems = []
    for _ in range(2 * len(MESSAGES)):
        line = (await asyncio.wait_for(proc.stdout.readline(), 6)).decode().strip()
        if line == "TIMEOUT" or not line:
            problems.append("rust received nothing")
            break
        got = json.loads(line)
        ahead, behind = max(streams), min(streams)
        if ahead < len(MESSAGES) and got == typed(MESSAGES[ahead]):
            streams[streams.index(ahead)] += 1
        elif got == typed(MESSAGES[behind]):
            streams[streams.index(behind)] += 1
        else:
            problems.append(f"rust got {line}\n          want {json.dumps(typed(MESSAGES[behind]))}")
    await proc.wait()
    await py.flush()
    return problems


async def rust_to_python(kind: str, impl: str, hosts: list[str], fmt: str, py_keys: list[str] | None, rs_keys: list[str] | None) -> list[str]:
    """The Rust layer group_sends and sends; Python receives."""
    group = f"g{uuid.uuid4().hex[:12]}"
    py = layer(kind, impl, hosts, fmt, py_keys)
    channel = await py.new_channel()
    await py.group_add(group, channel)
    problems = []
    for msg in MESSAGES:
        for target in (["-group", group], ["-channel", channel]):
            proc = await peer([*peer_args(kind, hosts, fmt, rs_keys), "-mode", "send", *target, "-msg", json.dumps(peer_input(msg))])
            _, err = await proc.communicate()
            if proc.returncode:
                problems.append(f"rust send failed: {err.decode().strip()}")
                continue
            try:
                got = await asyncio.wait_for(py.receive(channel), 3)
            except TimeoutError:
                problems.append(f"python received nothing ({target[0]})")
                continue
            if typed(got) != typed(msg):
                problems.append(f"python got {json.dumps(typed(got))}\n          want {json.dumps(typed(msg))}")
    await py.flush()
    return problems


def peer_input(v: Any) -> Any:
    """Floats travel to layerpeer as {"$f": x} so 2.0 stays a float."""
    return typed(v)


async def main() -> int:
    one, two = [SHARD_1], [SHARD_1, SHARD_2]
    k = ["first-key", "second-key"]
    cases: list[tuple[str, str, str, list[str], str, list[str] | None, list[str] | None]] = []
    for kind in ("pubsub", "queue"):
        for impl, fmt, keys, hosts in itertools.product(IMPLS, ["msgpack", "json"], [None, k], [one, two]):
            for direction in ("py->rs", "rs->py"):
                cases.append((kind, direction, impl, hosts, fmt, keys, keys))
        # Key rotation: the receiver knows the sender's key as its second key.
        for impl in IMPLS:
            cases.append((kind, "py->rs", impl, two, "msgpack", ["old"], ["new", "old"]))
            cases.append((kind, "rs->py", impl, two, "msgpack", ["new", "old"], ["old"]))

    failures = 0
    for kind, direction, impl, hosts, fmt, py_keys, rs_keys in cases:
        run = python_to_rust if direction == "py->rs" else rust_to_python
        problems = await run(kind, impl, hosts, fmt, py_keys, rs_keys)
        label = (
            f"{direction:7} {impl:15} {fmt:8} shards={len(hosts)} "
            f"py_keys={py_keys or '-'} rs_keys={rs_keys or '-'}"
        ) + ("" if kind == "pubsub" else f" layer={kind}")
        print(("ok  " if not problems else "FAIL") + "  " + label)
        for p in problems[:3]:
            print("        " + p)
        failures += bool(problems)
    print(f"\n{len(cases) - failures}/{len(cases)} cases passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

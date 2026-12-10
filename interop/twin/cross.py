"""Two chanx servers share one Redis layer: clients on each must see the other's traffic."""

import asyncio
import json
import sys
import urllib.request
from typing import Any

from websockets.asyncio.client import ClientConnection, connect

PY, RS = sys.argv[1], sys.argv[2]  # any two servers; the names only label the checks
QUIET = 0.3


async def open_ws(base: str, path: str) -> ClientConnection:
    return await connect(f"ws://{base}{path}")


async def drain(ws: ClientConnection) -> list[Any]:
    frames = []
    while True:
        try:
            frames.append(json.loads(await asyncio.wait_for(ws.recv(), QUIET)))
        except TimeoutError:
            return frames


async def post(base: str, path: str, body: dict[str, Any]) -> None:
    req = urllib.request.Request(
        f"http://{base}{path}", data=json.dumps(body).encode(), method="POST",
        headers={"Content-Type": "application/json"},
    )
    await asyncio.to_thread(urllib.request.urlopen, req)


def room_event(body: str, author: str = "anonymous", likes: int = 0, seq: int | None = None) -> dict[str, Any]:
    frame: dict[str, Any] = {
        "version": 1, "topic": "room:lobby", "action": "room_event",
        "payload": {"body": body, "author": author, "likes": likes},
    }
    if seq is not None:
        frame["seq"] = seq
    return frame


failures = 0


def check(label: str, got: dict[str, list[Any]], want: dict[str, list[Any]]) -> None:
    global failures
    ok = got == want
    failures += not ok
    print(("ok  " if ok else "FAIL") + "  " + label)
    if not ok:
        for name in sorted(set(got) | set(want)):
            if got.get(name) != want.get(name):
                print(f"        {name}: got  {json.dumps(got.get(name))}")
                print(f"        {name}: want {json.dumps(want.get(name))}")


async def main() -> int:
    # chat: rroups and events across servers
    pc, rc = await open_ws(PY, "/ws/chat/lobby"), await open_ws(RS, "/ws/chat/lobby")
    await drain(pc), await drain(rc)

    await pc.send(json.dumps({"action": "chat", "payload": {"message": "from python"}}))
    check("python chat reaches the rust socket (group message)",
          {"pc": await drain(pc), "rc": await drain(rc)},
          {"pc": [], "rc": [{"action": "chat_notification", "payload": {"room": "lobby", "message": "from python"}}]})

    await rc.send(json.dumps({"action": "chat", "payload": {"message": "from rust"}}))
    check("rust chat reaches the python socket (group message)",
          {"pc": await drain(pc), "rc": await drain(rc)},
          {"pc": [{"action": "chat_notification", "payload": {"room": "lobby", "message": "from rust"}}], "rc": []})

    announce = {"action": "announcement", "payload": {"text": "deploy"}}
    for name, base in (("python", PY), ("rust", RS)):
        await post(base, "/announce/lobby", {"text": "deploy"})
        check(f"{name} broadcast_event reaches both servers' sockets (channel event)",
              {"pc": await drain(pc), "rc": await drain(rc)}, {"pc": [announce], "rc": [announce]})

    # topics: same rroup name on both sides, seq and ints preserved
    ph, rh = await open_ws(PY, "/ws/topics"), await open_ws(RS, "/ws/topics")
    for ws in (ph, rh):
        await ws.send(json.dumps({"action": "subscribe", "topic": "room:lobby"}))
        await drain(ws)

    await post(PY, "/topic/lobby?seq=7", {"body": "py http", "likes": 3})
    want = [room_event("py http", likes=3, seq=7)]
    check("python Topic.broadcast(seq=7) reaches both", {"ph": await drain(ph), "rh": await drain(rh)}, {"ph": want, "rh": want})

    await post(RS, "/topic/lobby?seq=8", {"body": "rust http", "likes": 4})
    want = [room_event("rust http", likes=4, seq=8)]
    check("rust broadcast_topic(seq=8) reaches both", {"ph": await drain(ph), "rh": await drain(rh)}, {"ph": want, "rh": want})

    await rh.send(json.dumps({"action": "post", "topic": "room:lobby", "payload": {"body": "rust post", "author": "g", "likes": 5}}))
    want = [room_event("rust post", author="g", likes=5)]
    check("a post on the rust socket reaches both", {"ph": await drain(ph), "rh": await drain(rh)}, {"ph": want, "rh": want})

    await ph.send(json.dumps({"action": "post", "topic": "room:lobby", "payload": {"body": "py post", "likes": 6}}))
    want = [room_event("py post", likes=6)]
    check("a post on the python socket reaches both", {"ph": await drain(ph), "rh": await drain(rh)}, {"ph": want, "rh": want})

    # a dedicated topic route on rust, fed by python
    rr = await open_ws(RS, "/ws/topics/room/lobby")
    await drain(rr)
    await post(PY, "/topic/lobby?seq=9", {"body": "to route"})
    want = [room_event("to route", seq=9)]
    check("python broadcast reaches a rust dedicated topic route",
          {"ph": await drain(ph), "rh": await drain(rh), "rr": await drain(rr)}, {"ph": want, "rh": want, "rr": want})

    # unsubscribe on rust leaves the shared rroup
    await rh.send(json.dumps({"action": "unsubscribe", "topic": "room:lobby"}))
    await drain(rh)
    await post(PY, "/topic/lobby", {"body": "after leave"})
    want = [room_event("after leave")]
    check("after unsubscribing, the rust socket gets nothing",
          {"ph": await drain(ph), "rh": await drain(rh), "rr": await drain(rr)}, {"ph": want, "rh": [], "rr": want})

    for ws in (pc, rc, ph, rh, rr):
        await ws.close()
    print(f"\n{'all passed' if not failures else f'{failures} failed'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

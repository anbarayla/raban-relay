import os, time, secrets
from aiohttp import web, WSMsgType

TOKEN = os.environ.get("RELAY_TOKEN", "")
MAX_DOWN_MB = 50
rooms = {}  # room -> {"face": ws, "client": ws}


def allowed(request):
    return bool(TOKEN) and secrets.compare_digest(request.query.get("k", ""), TOKEN)


async def index(request):
    return web.Response(text="raban-relay ok\n")


async def speed_up(request):
    if not allowed(request):
        return web.Response(status=403, text="no\n")
    t0 = time.time()
    n = 0
    async for chunk in request.content.iter_chunked(65536):
        n += len(chunk)
    dt = max(time.time() - t0, 1e-6)
    return web.json_response({"bytes": n, "seconds": round(dt, 3),
                              "mbps": round(n * 8 / 1e6 / dt, 2)})


async def speed_down(request):
    if not allowed(request):
        return web.Response(status=403, text="no\n")
    try:
        mb = max(1, min(int(request.query.get("mb", "10")), MAX_DOWN_MB))
    except ValueError:
        mb = 10
    resp = web.StreamResponse(headers={
        "Content-Type": "application/octet-stream",
        "Content-Length": str(mb * 1048576)})
    await resp.prepare(request)
    for _ in range(mb):
        await resp.write(os.urandom(1048576))
    await resp.write_eof()
    return resp


async def ws_relay(request):
    if not allowed(request):
        return web.Response(status=403, text="no\n")
    room = request.query.get("room", "")[:64]
    role = request.query.get("role", "")
    if not room or role not in ("face", "client"):
        return web.Response(status=400, text="bad room or role\n")
    ws = web.WebSocketResponse(max_msg_size=8 * 1024 * 1024, heartbeat=20)
    await ws.prepare(request)
    r = rooms.setdefault(room, {})
    old = r.get(role)
    r[role] = ws
    if old is not None and not old.closed:
        await old.close()
    other = "client" if role == "face" else "face"
    try:
        async for msg in ws:
            peer = r.get(other)
            if peer is None or peer.closed:
                continue
            if msg.type == WSMsgType.BINARY:
                await peer.send_bytes(msg.data)
            elif msg.type == WSMsgType.TEXT:
                await peer.send_str(msg.data)
    finally:
        if r.get(role) is ws:
            del r[role]
        if not r:
            rooms.pop(room, None)
    return ws


app = web.Application(client_max_size=64 * 1024 * 1024)
app.router.add_get("/", index)
app.router.add_post("/speed/up", speed_up)
app.router.add_put("/speed/up", speed_up)
app.router.add_get("/speed/down", speed_down)
app.router.add_get("/ws", ws_relay)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=int(os.environ.get("PORT", "10000")))

"""TCP proxy for devnet-live.sh's heal scenarios (H, K).

Usage: devnet-proxy.py LISTEN_PORT TARGET_HOST:PORT FREEZE_FILE

Forwards every connection made to 127.0.0.1:LISTEN_PORT to the target. While
FREEZE_FILE exists, the bytes the client sends are read and held (the
connection stays open, nothing is dropped); the target's bytes keep flowing to
the client. Once the file is gone, the held bytes are sent in order. In the
devnet, the client is node N and the target node A's p2p port: N keeps hearing
A advance while A hears nothing from N.

When FREEZE_FILE holds "late" (the restore scenarios, L..Q), the first
HANDSHAKE_BYTES of each connection pass (tm2's secret connection: the 35-byte
ephemeral key, then 1044-byte frames: the authentication, then the NodeInfo),
and only what follows is held: a restarted N connects to A and hears it, but
its block requests never reach A.
"""

import asyncio
import os
import sys

HANDSHAKE_BYTES = 35 + 2 * 1044


async def pump(reader, writer, freeze=None):
    held = []
    seen = 0  # bytes read from this connection so far

    async def flush():
        while held:
            writer.write(held.pop(0))
        await writer.drain()

    def frozen(upto=None):
        # upto: the bytes read including the chunk at hand (default: so far).
        if freeze is None:
            return False
        try:
            with open(freeze) as f:
                mode = f.read().strip()
        except OSError:
            return False
        return mode != "late" or (seen if upto is None else upto) > HANDSHAKE_BYTES

    try:
        while True:
            if not frozen():
                await flush()
            # A short read timeout, so that the flag is looked at again
            # before each chunk is forwarded: nothing passes once it is set.
            try:
                data = await asyncio.wait_for(reader.read(65536), 0.2)
            except asyncio.TimeoutError:
                continue
            if not data:
                while frozen():
                    await asyncio.sleep(0.2)
                break
            before = seen
            seen += len(data)
            if frozen(seen):
                # In "late" mode a chunk may end the handshake and start what
                # follows: pass the handshake's part.
                cut = HANDSHAKE_BYTES - before
                if 0 < cut < len(data) and not frozen(before):
                    await flush()
                    writer.write(data[:cut])
                    await writer.drain()
                    data = data[cut:]
                held.append(data)  # keep reading, hold the bytes
                continue
            await flush()
            writer.write(data)
            await writer.drain()
        await flush()
    except (ConnectionError, OSError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main():
    port, target, freeze = int(sys.argv[1]), sys.argv[2], sys.argv[3]
    host, tport = target.rsplit(":", 1)

    async def handle(creader, cwriter):
        try:
            treader, twriter = await asyncio.open_connection(host, int(tport))
        except OSError:
            cwriter.close()
            return
        print(f"connection {cwriter.get_extra_info('peername')}", flush=True)
        await asyncio.gather(pump(creader, twriter, freeze), pump(treader, cwriter))

    server = await asyncio.start_server(handle, "127.0.0.1", port)
    async with server:
        await server.serve_forever()


asyncio.run(main())

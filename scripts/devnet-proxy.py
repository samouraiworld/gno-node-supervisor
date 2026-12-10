"""TCP proxy for devnet-live.sh's heal scenarios (H, K).

Usage: devnet-proxy.py LISTEN_PORT TARGET_HOST:PORT FREEZE_FILE

Forwards every connection made to 127.0.0.1:LISTEN_PORT to the target. While
FREEZE_FILE exists, the bytes the client sends are read and held (the
connection stays open, nothing is dropped); the target's bytes keep flowing to
the client. Once the file is gone, the held bytes are sent in order. In the
devnet, the client is node N and the target node A's p2p port: N keeps hearing
A advance while A hears nothing from N.
"""

import asyncio
import os
import sys


async def pump(reader, writer, freeze=None):
    held = []

    async def flush():
        while held:
            writer.write(held.pop(0))
        await writer.drain()

    try:
        while True:
            if freeze is not None and os.path.exists(freeze):
                # Keep reading so the client never blocks, hold the bytes.
                try:
                    data = await asyncio.wait_for(reader.read(65536), 0.2)
                except asyncio.TimeoutError:
                    continue
                if not data:
                    while os.path.exists(freeze):
                        await asyncio.sleep(0.2)
                    break
                held.append(data)
                continue
            await flush()
            data = await reader.read(65536)
            if not data:
                break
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

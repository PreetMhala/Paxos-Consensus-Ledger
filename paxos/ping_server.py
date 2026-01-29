import asyncio, struct, json

HEADER = struct.Struct("!I")

async def handle(reader, writer):
    try:
        while True:
            hdr = await reader.readexactly(4)
            (n,) = HEADER.unpack(hdr)
            data = await reader.readexactly(n)
            msg = json.loads(data.decode())
            print("Server got:", msg)
            resp = {"result": {"pong": True}}
            print("Server response:", resp)
            out = json.dumps(resp).encode()
            print("Server response:", out)
            writer.write(HEADER.pack(len(out)) + out)
            print("Server response:", await writer.drain())
            await writer.drain()
    except asyncio.IncompleteReadError:
        # client disconnected
        print("Client disconnected")
    finally:
        writer.close()
        print("Server closed")
        await writer.wait_closed()


async def main():
    server = await asyncio.start_server(handle, "127.0.0.1", 5001)
    print("Server listening on 5001")
    async with server:
        await server.serve_forever()

asyncio.run(main())

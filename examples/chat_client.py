"""Joins the chat room of `examples/chat_room.py` with a name, prints each message, posts one
message, and lists the members.

Start `examples/chat_room.py` first, then run `python examples/chat_client.py ann "hi all"`.
Press Ctrl+C to leave.
"""

import argparse
import asyncio
import os

from rivetkit.client import Client


async def chat(name, text):
    async with Client(os.environ.get("RIVET_ENDPOINT", "http://127.0.0.1:6420")) as client:
        room = client.get_or_create("chat_room", ["lobby"], params={"name": name})
        async with room.connect() as conn:
            conn.on("message", lambda author, message: print(f"{author}: {message}"))
            conn.on("kicked", lambda member: print(f"* {member} was kicked"))
            # The subscriptions go out before this call, so the room echoes the message back.
            await conn.post(text)
            print("members:", ", ".join(await conn.members()))
            await asyncio.Event().wait()


def main():
    parser = argparse.ArgumentParser(description="Join the chat room of examples/chat_room.py.")
    parser.add_argument("name", help="your name in the room")
    parser.add_argument("text", nargs="?", default="hello", help="the message to post")
    args = parser.parse_args()
    try:
        asyncio.run(chat(args.name, args.text))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

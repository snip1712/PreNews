import asyncio
import json
import logging
import os
import time

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")


logger.info("Starting ingestion process")

url = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"
state = "state.json"  # State file to store the last timestamp
temp_state = state + ".tmp"  # Temporary state file for atomic write
rotation_time = 100

async def main():
    timestamp = get_last_timestamp()
    async with connect(url) as websocket:
        
            while True:
                with open("messages.part", "a", encoding="utf-8") as f:  # noqa: ASYNC230
                    start = time.monotonic()
                    logger.info(f'starting to write the time is {start}')
                    try:
                        while time.monotonic() - start < rotation_time:
                            
                            message = await websocket.recv()
                            if isinstance(message, bytes):
                                message = message.decode("utf-8")
        
                            f.write(message + "\n")
                            timestamp = json.loads(message).get("time_us", timestamp)  # Update timestamp if present
        
                    except ConnectionClosed as e:
                        logger.warning(f"Connection closed with error: {e} at  {time.monotonic()}.")
                        raise
                        
                os.replace('messages.part',f'messages{timestamp}.jsonl')
                logger.info('rotaion complate.')
                save_last_timestamp(timestamp)
    



def get_last_timestamp():
    try:
        with open(state, "r") as state_file:
            stamp = json.load(state_file)
            return stamp.get("last_timestamp", None)
    except FileNotFoundError:
        return None


def save_last_timestamp(timestamp):
    with open(temp_state, "w") as temp_file:
        json.dump({"last_timestamp": timestamp}, temp_file)
    os.replace(temp_state, state)  # Atomic write to avoid corruption


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info('stoping the ingestino process.')
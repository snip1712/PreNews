import asyncio
import json
import logging
import os
import time
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)


ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"


part_path = RAW_DATA_DIR / "messages.part"


url = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"
STATE = DATA_DIR / "state.json"  # State file to store the last timestamp
TEMP_STATE = DATA_DIR / "state.json.tmp"  # Temporary state file for atomic write
rotation_time = 100


async def main():
    timestamp = get_last_timestamp()
    async with connect(url) as websocket:
        logger.info("connected to %s.", url)

        while True:
            with open(part_path, "w", encoding="utf-8") as f:  # noqa: ASYNC230
                start = time.monotonic()
                logger.info("starting to write.")
                try:
                    while time.monotonic() - start < rotation_time:
                        message = await websocket.recv()
                        if isinstance(message, bytes):
                            message = message.decode("utf-8")

                        f.write(message + "\n")
                        timestamp = json.loads(message).get(
                            "time_us", timestamp
                        )  # Update timestamp if present

                except ConnectionClosed as e:
                    logger.warning("Connection closed with error: %s.", e)
                    raise

            os.replace(part_path, RAW_DATA_DIR / f"messages{timestamp}.jsonl")
            logger.info("rotation compleat.")
            save_last_timestamp(timestamp)


def get_last_timestamp():
    try:
        with open(STATE, "r") as state_file:
            stamp = json.load(state_file)
            return stamp.get("last_timestamp", None)
    except FileNotFoundError:
        return None


def save_last_timestamp(timestamp):
    with open(TEMP_STATE, "w") as temp_file:
        json.dump({"last_timestamp": timestamp}, temp_file)
    os.replace(TEMP_STATE, STATE)  # Atomic write to avoid corruption


def file_setup():
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)


if __name__ == "__main__":
    try:
        file_setup()
        logger.info("Starting ingestion process")
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("stopping the ingestion process.")

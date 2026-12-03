import asyncio
import json
import logging
import os
import time
from collections import deque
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


base_url = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"
STATE = DATA_DIR / "state.json"  # State file to store the last timestamp
TEMP_STATE = DATA_DIR / "state.json.tmp"  # Temporary state file for atomic write
rotation_time = 100
rewind_amount = 5000000


async def main():
    saved_cursor = get_last_timestamp()

    if isinstance(saved_cursor, int):
        url = base_url + "&cursor=" + f"{saved_cursor - rewind_amount}"
    else:
        url = base_url

    async with connect(url) as websocket:
        logger.info("connected to %s.", url)

        while True:
            frame_count = 0
            last5 = deque(maxlen=5)
            with open(part_path, "w", encoding="utf-8") as f:  # noqa: ASYNC230
                start = time.monotonic()
                logger.info("starting to write.")
                try:
                    while time.monotonic() - start < rotation_time:
                        message = await websocket.recv()
                        if isinstance(message, bytes):
                            message = message.decode("utf-8")

                        f.write(message + "\n")
                        last5.append(message)
                        frame_count += 1
                except ConnectionClosed as e:
                    logger.warning("Connection closed with error: %s.", e)
                    raise
                f.flush()
                os.fsync(f.fileno())

            new_cursor = resolve_timestamp(last5)
            if new_cursor is not None:
                os.replace(part_path, RAW_DATA_DIR / f"messages{new_cursor}.jsonl")
                logger.info("rotation compleat.")
                save_last_timestamp(new_cursor)
            else:
                logger.error(
                    "DROPPED WINDOW: no valid timestamp in last 5 frames (frames=%s, sample=%.100s)",
                    frame_count,
                    last5[-1],
                )
                os.remove(part_path)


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
        temp_file.flush()
        os.fsync(temp_file.fileno())
    os.replace(TEMP_STATE, STATE)  # Atomic write to avoid corruption


def file_setup():
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)


def resolve_timestamp(frames: deque[str]) -> int | None:
    timestamp = None
    for frame in reversed(frames):
        try:
            time_cursor = json.loads(frame).get("time_us")
            if isinstance(time_cursor, int):
                timestamp = time_cursor
                break
        except (json.JSONDecodeError, AttributeError) as e:
            logger.warning("Skipping bad frame (%s): %.100s", type(e).__name__, frame)
    return timestamp


if __name__ == "__main__":
    try:
        file_setup()
        logger.info("Starting ingestion process")
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("stopping the ingestion process.")

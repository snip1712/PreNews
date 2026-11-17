import asyncio
import json    
from websockets.asyncio.client import connect
import logging
from websockets.exceptions import ConnectionClosed

logging.basicConfig(level=logging.INFO)
logging.info("Starting ingestion process")

url = 'wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post'

async def main():
    async with connect(url) as websocket:
        with open('messages.json', 'a',encoding = 'utf-8') as f:
            count = 0
            while count < 200:
                try:
                    message = await websocket.recv()
                except ConnectionClosed as e:
                    logging.warning(f"Connection closed with error: {e} after receiving {count} messages.")
                    break

                if isinstance(message, bytes):
                    message = message.decode('utf-8')
                f.write(message + '\n')
                if count % 100 == 0:  # Logging every 100 messages
                    logging.info(f"Received message {count}")
                count += 1

if __name__ == "__main__":
    asyncio.run(main())
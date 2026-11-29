import asyncio
import json    
from websockets.asyncio.client import connect
import logging
from websockets.exceptions import ConnectionClosed
import os
logging.basicConfig(level=logging.INFO)
logging.info("Starting ingestion process")

url = 'wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post'
state = 'state.json'  # State file to store the last timestamp
temp_state = state+'.tmp'  # Temporary state file for atomic write

    
async def main():
    count = 0
    timestamp = get_last_timestamp()
    
    async with connect(url) as websocket:
        with open('messages.json', 'a',encoding = 'utf-8') as f:
            while count < 200:

                try:
                    message = await websocket.recv()
                except ConnectionClosed as e:
                    logging.warning(f"Connection closed with error: {e} after receiving {count} messages.")
                    break

                if isinstance(message, bytes): message = message.decode('utf-8')

                f.write(message + '\n')
                timestamp = json.loads(message).get('time_us', timestamp)  # Update timestamp if present

                if count % 100 == 0:  # Logging every 100 messages
                    logging.info(f"Received message {count}")
                count += 1
        save_last_timestamp(timestamp)



def get_last_timestamp():
    try:
        with open(state, 'r') as state_file:
            stamp = json.load(state_file)
            return stamp.get('last_timestamp', None)
    except FileNotFoundError:
        return None  

def save_last_timestamp(timestamp):
    with open(temp_state, 'w') as temp_file:
        json.dump({'last_timestamp': timestamp}, temp_file)
    os.replace(temp_state, state)  # Atomic write to avoid corruption


if __name__ == "__main__":
    
    asyncio.run(main())
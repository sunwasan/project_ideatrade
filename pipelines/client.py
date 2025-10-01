
import asyncio
import websockets
import json
import ssl

async def client(symbol:str, category:str = 'tickmatch'):
    """WebSocket client to subscribe to real-time updates for a given symbol
    Args:
        symbol (str): The symbol to subscribe to (e.g., "ZMK26")
        category (str): The type of data to subscribe to (default: "tickmatch") ['tickmatch', 'bidask']

    """
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    # Use secure WebSocket connection
    uri = f"wss://172.18.1.81:8011"

    # Connect to WebSocket server
    async with websockets.connect(uri, ssl=ssl_context) as websocket:
        # Subscribe to additional symbol
        await websocket.send(json.dumps({
            "action": "subscribe", 
            "symbol": symbol,
            "category": category
        }))
        
        # Listen for messages
        async for message in websocket:
            data = json.loads(message)
            print(f"Received: {data}")

if __name__ == "__main__":
    asyncio.run(client("S50U25", "tickmatch"))  

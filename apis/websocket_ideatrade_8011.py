import asyncio
import json
import redis.asyncio as redis
import websockets
import ssl
import pathlib

subscriptions = {}  
redis_channels = {}  

async def redis_listener(category, symbol, redis_client):
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(f"realtime:{category}:{symbol}")
    async for msg in pubsub.listen():
        if msg["type"] == "message":
            data = msg["data"].decode() if isinstance(msg["data"], bytes) else msg["data"]
            # broadcast to all WebSocket clients
            channel_key = f"{category}:{symbol}"
            for ws in list(subscriptions.get(channel_key, [])):
                try:
                    await ws.send(json.dumps({"symbol": symbol, "category": category, "data": data}))
                except:
                    subscriptions[channel_key].discard(ws)

def cleanup_connection(ws):
    """Remove websocket connection from all subscriptions and clean up empty channels"""
    channels_to_cleanup = []
    for channel_key, ws_set in subscriptions.items():
        if ws in ws_set:
            ws_set.discard(ws)
            if not ws_set:  # nobody left
                channels_to_cleanup.append(channel_key)
    
    for channel_key in channels_to_cleanup:
        if channel_key in redis_channels:
            redis_channels[channel_key].cancel()
            del redis_channels[channel_key]
        if channel_key in subscriptions and not subscriptions[channel_key]:
            del subscriptions[channel_key]

async def handler(ws):
    redis_client = redis.Redis(host="172.18.1.81", port=6378)
    try:
        async for message in ws:
            try:
                req = json.loads(message)
                action, category, symbol = req["action"], req["category"], req["symbol"]
                channel_key = f"{category}:{symbol}"
                
                if action == "subscribe":
                    subscriptions.setdefault(channel_key, set()).add(ws)

                    snapshot = await redis_client.get(f"realtime:{category}:{symbol}")
                    if snapshot:
                        try:
                            await ws.send(json.dumps({"symbol": symbol, "category": category, "data": snapshot.decode()}))
                        except:
                            subscriptions[channel_key].discard(ws)

                    if channel_key not in redis_channels:
                        redis_channels[channel_key] = asyncio.create_task(
                            redis_listener(category, symbol, redis_client)
                        )

                elif action == "unsubscribe":
                    if channel_key in subscriptions:
                        subscriptions[channel_key].discard(ws)
                        if not subscriptions[channel_key]:  # nobody left
                            redis_channels[channel_key].cancel()
                            del redis_channels[channel_key]
                            del subscriptions[channel_key]
            except json.JSONDecodeError:
                continue  
            except websockets.exceptions.ConnectionClosed:
                break  
    except websockets.exceptions.ConnectionClosed:
        pass  # Handle connection closed gracefully
    finally:
        cleanup_connection(ws)
        await redis_client.aclose()

async def main():
    # Create SSL context for secure WebSocket
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

    cert_path = pathlib.Path(__file__).parent / ".." / ".." / 'credential' / "cert.pem"
    key_path = pathlib.Path(__file__).parent / ".." / ".." / 'credential' / "key.pem"
    
    if cert_path.exists() and key_path.exists():
        ssl_context.load_cert_chain(cert_path, key_path)
        # Start secure WebSocket server
        async with websockets.serve(handler, "0.0.0.0", 8011, ssl=ssl_context):
            print("Secure WebSocket broker started on wss://0.0.0.0:8011")
            await asyncio.Future()  # run forever
    else:
        # Fallback to plain WebSocket if no certificates found
        print("SSL certificates not found, starting plain WebSocket server")
        async with websockets.serve(handler, "0.0.0.0", 8010):
            print("Plain WebSocket broker started on ws://0.0.0.0:8010")
            await asyncio.Future()  # run forever

if __name__ == "__main__":
    asyncio.run(main())

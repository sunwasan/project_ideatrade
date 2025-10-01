import subprocess
import argparse
import sys

redis_server_path = "C:/Users/vps/Redis-x64-3.0.504/redis-server.exe"

def start_redis_server():
    parser = argparse.ArgumentParser(description="Start a Redis server")
    parser.add_argument("--port", type=int, default=6378, help="Port to run Redis on")
    parser.add_argument("--config", type=str, help="Path to Redis config file")
    parser.add_argument("--bind", type=str, default="172.18.1.81", help="Bind address for Redis")
    parser.add_argument("--dir", type=str, default="./", help="Working directory for Redis")
    args = parser.parse_args()

    redis_cmd = [redis_server_path]

    if args.config:
        redis_cmd.append(args.config)
    else:
        redis_cmd.extend(["--port", str(args.port)])
        redis_cmd.extend(["--bind", args.bind])
        redis_cmd.extend(["--dir", args.dir])

    try:
        print(f"Starting Redis server: {' '.join(redis_cmd)}")
        # On Windows, run in a new console instead of daemon
        process = subprocess.Popen(redis_cmd, creationflags=subprocess.CREATE_NEW_CONSOLE)
        print("Redis server started. Close the console to stop the server.")

    except FileNotFoundError:
        print("Error: redis-server not found", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Error starting Redis server: {e}", file=sys.stderr)
        sys.exit(1)
        
if __name__ == "__main__":
    start_redis_server()


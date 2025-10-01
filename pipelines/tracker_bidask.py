import queue
import threading
import json
import pandas as pd
import time
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from datetime import datetime
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer
import redis
file_dir = Path(__file__).resolve().parent
sys.path.append(str(file_dir))

from tickmatch_flow import *
import asyncio

# Configure logging
logging.basicConfig(
    filename=file_dir / "realtime_modifications.log", 
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

track_dir = Path("X:/TickMatch/")
redis_client = redis.Redis(host='172.18.1.81', port=6378, db=0)

# Global queue and thread pool
file_queue = queue.Queue(maxsize=1000)  # Prevent unbounded growth
MAX_WORKERS = 4  # Adjust based on your system
shutdown_event = threading.Event()

def worker_thread():
    """Worker thread that processes files from the queue"""
    while not shutdown_event.is_set():
        try:
            # Get file path from queue with timeout
            file_path = file_queue.get(timeout=1)
            if file_path is None:  # Poison pill to stop worker
                break
                
            process_file(file_path)  
            file_queue.task_done()         
        except queue.Empty:
            continue  # Timeout occurred, check shutdown event
        except Exception as e:
            logger.error(f"Worker thread error: {e}")
            file_queue.task_done()


def process_file(file_path: str):
    """Process a single file"""
    try:
        path = Path(file_path)
        
        # Add some validation
        if not path.exists():
            logger.warning(f"File no longer exists: {file_path}")
            return
            
        if not path.suffix.lower() in ['.csv', '.txt', '.parquet']:  # Adjust extensions as needed
            logger.debug(f"Skipping non-data file: {file_path}")
            return
            
        logger.info(f"Processing file: {file_path}")
        
        raw_df = read_path(Path(path))
        intra_df = agg_intraday(raw_df)
        intra_df['time'] = intra_df['time'].astype(str)
        intra_df = intra_df[['time','close','flow']]
        intra_json = intra_df.to_dict(orient='records')
        
        # Extract symbol from directory structure
        symbol = path.parts[-2] if len(path.parts) >= 2 else "UNKNOWN"
        
        # Publish to Redis
        redis_client.publish(f"realtime:{symbol}", json.dumps(intra_json))
        redis_client.set(f"realtime:{symbol}", json.dumps(intra_json))
        
        logger.info(f"Successfully published to Redis: realtime:{symbol}")
        print(f"Published to Redis: realtime:{symbol} at {datetime.now().isoformat()}")
        
    except Exception as e:
        logger.error(f"Error processing file {file_path}: {e}")

class MyEventHandler(FileSystemEventHandler):
    def __init__(self):
        super().__init__()
        self.last_modified = {}  # Track last modification times to avoid duplicates
        self.debounce_seconds = 2  # Minimum time between processing same file
        
    def on_modified(self, event):
        if event.is_directory:
            return
            
        file_path = event.src_path
        current_time = time.time()
        
        # Debounce: ignore rapid successive modifications of the same file
        if file_path in self.last_modified:
            if current_time - self.last_modified[file_path] < self.debounce_seconds:
                logger.debug(f"Debouncing file: {file_path}")
                return
        
        self.last_modified[file_path] = current_time
        
        try:
            # Add to queue for processing
            if not file_queue.full():
                file_queue.put(file_path)
                print(f"File queued: {file_path} at {datetime.now().isoformat()}")
                logger.info(f"File queued: {file_path}")
            else:
                logger.warning(f"Queue full, dropping file: {file_path}")
                
        except Exception as e:
            logger.error(f"Error handling file modification: {e}")

def main():
    """Main function with proper threading setup"""
    event_handler = MyEventHandler()
    observer = Observer()
    
    # Start worker threads
    workers = []
    for i in range(MAX_WORKERS):
        worker = threading.Thread(target=worker_thread, name=f"Worker-{i}")
        worker.daemon = True
        worker.start()
        workers.append(worker)
        logger.info(f"Started worker thread: Worker-{i}")
    
    try:
        observer.schedule(event_handler, str(track_dir), recursive=True)
        observer.start()
        logger.info(f"Started monitoring directory: {track_dir}")
        print(f"Started monitoring {track_dir} with {MAX_WORKERS} worker threads...")
        
        # Keep main thread alive
        while True:
            time.sleep(1)
            # Optional: Print queue status periodically
            if file_queue.qsize() > 0:
                print(f"Queue size: {file_queue.qsize()}")
            
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        print("Shutting down...")
        
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        
    finally:
        # Graceful shutdown
        logger.info("Starting graceful shutdown...")
        
        # Stop file observer
        observer.stop()
        observer.join()
        
        # Signal worker threads to stop
        shutdown_event.set()
        
        # Send poison pills to wake up waiting workers
        for _ in range(MAX_WORKERS):
            try:
                file_queue.put(None, timeout=1)
            except queue.Full:
                pass
        
        # Wait for all workers to finish
        for worker in workers:
            worker.join(timeout=5)  # 5 second timeout
            if worker.is_alive():
                logger.warning(f"Worker {worker.name} did not shut down gracefully")
        
        # Wait for queue to be empty (with timeout)
        try:
            file_queue.join()  # Wait for all tasks to be done
        except:
            pass
            
        logger.info("Shutdown complete")
        print("Shutdown complete")

# Alternative implementation using ThreadPoolExecutor (simpler but less control)
def main_with_executor():
    """Alternative main function using ThreadPoolExecutor"""
    event_handler = MyEventHandler()
    observer = Observer()
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="FileProcessor") as executor:
        try:
            observer.schedule(event_handler, str(track_dir), recursive=True)
            observer.start()
            logger.info(f"Started monitoring directory: {track_dir}")
            
            # Process files from queue
            while True:
                try:
                    file_path = file_queue.get(timeout=1)
                    if file_path is None:
                        break
                    
                    # Submit to thread pool
                    future = executor.submit(process_file, file_path)
                    # Optionally handle the future result
                    
                    # file_queue.task_done()
                    
                except queue.Empty:
                    continue
                    
        except KeyboardInterrupt:
            logger.info("Shutting down...")
            print("Shutting down...")
            
        finally:
            observer.stop()
            observer.join()
            logger.info("Observer stopped")

if __name__ == "__main__":
    # Choose which implementation to use
    main()  # Use the manual thread management
    # main_with_executor()  # Or use ThreadPoolExecutor
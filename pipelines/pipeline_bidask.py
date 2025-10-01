




# Standard library imports
import asyncio
import csv
import logging
import os
import shutil
import sys
import urllib.parse
from datetime import date, time
from pathlib import Path
from multiprocessing import Pool

# Third-party imports
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv
from prefect import flow, task, get_run_logger
from prefect.task_runners import ConcurrentTaskRunner, ThreadPoolTaskRunner
from tqdm import tqdm

# Environment and path setup
load_dotenv()
# PROJECT_DIR = Path(os.getenv('PROJECT_DIR', default='')).resolve()
# sys.path.append(str(PROJECT_DIR))




# Directory structure
file_dir = Path(__file__).resolve().parent
ideatrade_dir = file_dir.parent
deploy_dir = ideatrade_dir.parent

sys.path.append(str(ideatrade_dir))
from utils import is_used_symbol, query

# Data directories
ba_dest = ideatrade_dir / 'data' / 'bidask'
ba_daily_dest = ba_dest / 'daily'
ba_intraday_dest = ba_dest / 'intraday'

# Source data configuration
RAW_BIDASK_SRC = os.getenv('RAW_BIDASK_SRC')
raw_bidask_src = Path(RAW_BIDASK_SRC)

# Create directories if they don't exist
ba_daily_dest.mkdir(parents=True, exist_ok=True)
ba_intraday_dest.mkdir(parents=True, exist_ok=True)

# Symbol configuration
src_symbols = [sym.name for sym in raw_bidask_src.glob("*") if is_used_symbol(sym.name)]
dest_symbols = [path.stem for path in ba_daily_dest.glob("*.parquet")]
dest_symbols = [sym for sym in dest_symbols if is_used_symbol(sym)]
missing_symbols = sorted(list(set(src_symbols) - set(dest_symbols)))

def ensure_path(path) -> Path:
    """Convert string to Path if needed."""
    return Path(path) if isinstance(path, str) else path

def date_from_path(path: Path) -> str:
    """Extract date from file path."""
    path = ensure_path(path)
    return path.stem.replace(".", "-")

def symbol_from_path(path: Path) -> str:
    """Extract symbol from file path."""
    path = ensure_path(path)
    return path.parent.name

def get_symbol_bidask_paths(src_dir: Path, symbol: str) -> list[Path]:
    """Get all bidask file paths for a symbol."""
    src_dir = ensure_path(src_dir)
    symbol_dir = src_dir / symbol
    return list(symbol_dir.glob("*.csv")) if symbol_dir.exists() else []

def validate_today_data_exists(symbol: str):
    """Validate that today's date exists in source data for a specific symbol."""
    today_str = date.today().strftime("%Y-%m-%d")
    symbol_paths = get_symbol_bidask_paths(raw_bidask_src, symbol)
    dates = [date_from_path(path) for path in symbol_paths]
    return today_str in dates

# ============================================================================
# DATA PROCESSING FUNCTIONS
# ============================================================================

def read_path(file_path: Path) -> pd.DataFrame:
    """Process bid-ask data from a CSV file and return a cleaned DataFrame."""
    file_path = ensure_path(file_path)
    # bidask_df = (
    #     read_raw_bidask_data(file_path)
    #     .pipe(_align_columns)
    #     .pipe(_remove_unchanged_volume)
    #     .reset_index(drop=True)
    #     .fillna(0)
    # )
    raw_bidask_df = read_raw_bidask_data(file_path)
    if raw_bidask_df.empty:
        return pd.DataFrame()
    
    bidask_df = (
        raw_bidask_df
        .pipe(_align_columns)
        .pipe(_remove_unchanged_volume)
        .reset_index(drop=True)
        .fillna(0)
    )

    volume_columns = [col for col in bidask_df.columns if 'vol' in col]
    price_columns = [col for col in bidask_df.columns if (('ask' in col) or ('bid' in col)) and not ('vol' in col)]
    bidask_df[volume_columns] = bidask_df[volume_columns].astype(int)
    bidask_df[price_columns] = bidask_df[price_columns].astype(float)
    
    return bidask_df 


def read_raw_bidask_data(file_path: Path) -> pd.DataFrame:
    """Read raw bid-ask data from CSV file and extract basic information."""
    file_path = ensure_path(file_path)
    symbol = symbol_from_path(file_path)
    date_str = date_from_path(file_path)
    
    all_rows = []
    with open(file_path, 'r', encoding='utf-16le') as file:
        reader = csv.reader(file, delimiter='\t')
        for row in reader:
            all_rows.append(row)
            
    # Convert the data to a DataFrame
    df = pd.DataFrame(all_rows[1:])
    df.columns = ['time'] + [str(i) for i in range(1, len(df.columns))]
    df['time'] = pd.to_datetime(df['time'], format='%Y.%m.%d %H:%M:%S')
    df['date'] = df['time'].dt.date.astype(str)
        
    df = df[df['date'] == date_str].reset_index(drop=True)
    df['symbol'] = symbol
    df.replace('', np.nan, inplace=True)
    return df


def _fill_missing_price_columns(values, max_price_columns):
    """Fill missing price and volume columns to ensure consistent structure."""
    price_values = [v for v in values if pd.notnull(v) and '.' in str(v) and str(v) != '0.0']
    price_values = price_values + [0] * (max_price_columns - len(price_values))
    
    volume_values = [v for v in values if pd.notnull(v) and '.' not in str(v) and str(v) != '0.0']
    volume_values = volume_values + [0] * (max_price_columns - len(volume_values))

    new_values = price_values + volume_values
    return new_values


def _remove_unchanged_volume(bidask_df: pd.DataFrame) -> pd.DataFrame:
    """Remove rows where volume columns haven't changed from previous row."""
    volume_columns = [col for col in bidask_df.columns if 'vol' in col]
    volume_unchanged = bidask_df[volume_columns] == bidask_df[volume_columns].shift(1)
    unchanged_indices = bidask_df[volume_unchanged.all(axis=1)].index
    bidask_df.drop(unchanged_indices, inplace=True)
    return bidask_df


def _align_columns(raw_bidask_df: pd.DataFrame) -> pd.DataFrame:
    """Align and organize bid-ask columns into standardized format."""
    id_columns = ['time', 'date', 'symbol']
    numeric_df = raw_bidask_df.drop(columns=id_columns)

    price_columns = [col for col in numeric_df.columns if any('.' in str(val) for val in numeric_df[col].unique())]
    if len(price_columns) > 10:
        max_price_columns = 20
    else:
        max_price_columns = 10

    # Transpose and process each column
    numeric_df_transposed = numeric_df.T
    new_numeric_data = []

    for col in numeric_df_transposed:
        new_values = _fill_missing_price_columns(numeric_df_transposed[col].values, max_price_columns)
        new_numeric_data.append(new_values)
    
    result_df = pd.DataFrame(new_numeric_data)

    # Create standardized column names
    num_sections = max_price_columns // 2
    columns = (
        [f"ask{i}" for i in range(1, num_sections + 1)] + 
        [f"bid{i}" for i in range(1, num_sections + 1)] + 
        [f"askvol{i}" for i in range(1, num_sections + 1)] + 
        [f"bidvol{i}" for i in range(1, num_sections + 1)]
    )
    result_df.columns = columns
    
    # Convert to numeric
    for col in result_df.columns:
        result_df[col] = pd.to_numeric(result_df[col], errors='coerce')
    
    # Combine with ID columns
    result_df = pd.concat([raw_bidask_df[id_columns], result_df], axis=1)
    
    # Ensure all required columns exist
    required_columns = (
        [f'ask{i}' for i in range(1, 21)] + 
        [f'bid{i}' for i in range(1, 21)] + 
        [f'askvol{i}' for i in range(1, 21)] + 
        [f'bidvol{i}' for i in range(1, 21)]
    )
    missing_columns = set(required_columns) - set(result_df.columns)
    for col in missing_columns:
        result_df[col] = 0
    
    # Reorder columns
    sorted_columns = list(set(result_df.columns) - set(required_columns)) + required_columns
    result_df = result_df[sorted_columns]
    
    return result_df


def agg_daily(bidask_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate bidask data to daily frequency."""
    if bidask_df.empty:
        return pd.DataFrame()
    
    # Calculate metrics
    volume_metrics = calculate_bidask_metrics(bidask_df)
    peak_signals = calculate_peak_signals(bidask_df)
    
    # Combine metrics into daily aggregation
    daily_data = {
        'date': bidask_df['date'].iloc[0],
        'symbol': bidask_df['symbol'].iloc[0],
        **volume_metrics,
        **peak_signals
    }
    
    return pd.DataFrame([daily_data])

def calculate_bidask_metrics(bidask_df: pd.DataFrame) -> dict:
    """Calculate bid-ask volume metrics from the DataFrame."""
    df = bidask_df.copy()
    try:
        bid_volume_columns = [col for col in df.columns if 'bidvol' in col]
        ask_volume_columns = [col for col in df.columns if 'askvol' in col]

        total_bid_volume = df[bid_volume_columns].sum().sum()
        total_ask_volume = df[ask_volume_columns].sum().sum()
        num_rows = len(df)

        average_ask_volume = total_ask_volume / num_rows if num_rows > 0 else 0
        average_bid_volume = total_bid_volume / num_rows if num_rows > 0 else 0

        return {
            'askvol': total_ask_volume, 
            'bidvol': total_bid_volume, 
            'n_row': num_rows, 
            'askavg': average_ask_volume, 
            'bidavg': average_bid_volume
        }
    except Exception as e:
        return {
            'askvol': 0, 
            'bidvol': 0, 
            'n_row': 0, 
            'askavg': 0, 
            'bidavg': 0
        }


def calculate_peak_signals(bidask_df: pd.DataFrame) -> dict:
    """Calculate peak signal metrics from the DataFrame."""
    df = bidask_df.copy()
    try:
        peak = df.copy()
        
        if 'ask10' in peak.columns:
            peak['ask0'] = peak['ask10']
            peak.drop(columns=['ask10'], inplace=True)
        elif 'ask5' in peak.columns:
            peak['ask0'] = peak['ask5']
            peak.drop(columns=['ask5'], inplace=True)
            
        peak['prev_bid'] = peak['bid1'].shift(-1).copy()
        peak['prev_ask'] = peak['ask0'].shift(-1).copy()
        condition = (peak['bid1'] != peak['prev_bid']) | (peak['ask0'] != peak['prev_ask'])
        peak = peak[condition]

        peak['prev_bid'] = peak['bid1'].shift()
        peak['prev_ask'] = peak['ask0'].shift()

        peak['prev_prev_bid'] = peak['bid1'].shift(2)
        peak['prev_prev_ask'] = peak['ask0'].shift(2)

        peak['prev_prev_prev_bid'] = peak['bid1'].shift(3)
        peak['prev_prev_prev_ask'] = peak['ask0'].shift(3)

        peak['bid'] = 0
        peak['ask'] = 0

        peak['ask'] = np.where((peak['ask0'] == peak['prev_bid']) & (peak['ask0'] == peak['prev_prev_ask']) & (peak['ask0'] != peak['prev_prev_prev_bid']), 1, 0)
        peak['bid'] = np.where((peak['bid1'] == peak['prev_ask']) & (peak['bid1'] == peak['prev_prev_bid']) & (peak['bid1'] != peak['prev_prev_prev_ask']), 1, 0)

        peak = peak[['time', 'bid', 'ask']]
        peak['all_signals'] = peak['bid'] + peak['ask']
        
        total_signals = peak['all_signals'].sum()
        bid_signals = peak['bid'].sum()
        ask_signals = peak['ask'].sum()
        
        return {
            'all_sig': total_signals, 
            'bid_sig': bid_signals, 
            'ask_sig': ask_signals
        }
    except Exception as e:
        return {
            'all_sig': 0, 
            'bid_sig': 0, 
            'ask_sig': 0
        }
        
# ============================================================================
# PARQUET OPERATIONS
# ============================================================================

def is_valid_parquet(file_path: Path) -> bool:
    """Quickly checks if a Parquet file is valid."""
    file_path = ensure_path(file_path)
    try:
        pq.ParquetFile(file_path)
        return True
    except Exception as e:
        get_run_logger().warning(f"Invalid Parquet file {file_path} - {e}")
        return False

def update_parquet(df: pd.DataFrame, dest_path: Path, symbol: str, date: str):
    """Update parquet file with new data."""
    dest_path = ensure_path(dest_path)
    
    if df is None or df.empty:
        get_run_logger().warning(f"[{symbol} - {date}] - DataFrame is empty or None. Skipping update.")
        return

    try:
        df.to_parquet(dest_path, engine="fastparquet", append=dest_path.exists())
    except Exception as e:
        get_run_logger().error(f"[{symbol} - {date}] - Failed to update Parquet {dest_path}: {e}")

def finalize_parquet(path: Path, subset: list | None, sort_by: list[str]):
    """Clean, sort, and overwrite parquet files."""
    path = ensure_path(path)
    
    if not path.exists():
        return
    
    try:
        df = pd.read_parquet(path)
        if subset:
            df = df.drop_duplicates(subset=subset, keep="last")
        else:
            df = df.drop_duplicates(keep="last")
        df.sort_values(sort_by).reset_index(drop=True).to_parquet(path, engine="fastparquet")
    except Exception as e:
        get_run_logger().error(f"Error finalizing parquet {path}: {e}")

# ============================================================================
# PROCESSING FUNCTIONS
# ============================================================================

def process_single_path(path: Path) -> tuple[str, str, bool]:
    """Process a single path and return processing results."""
    path = ensure_path(path)
    symbol = symbol_from_path(path)
    date_str = date_from_path(path)
    

    intra_ba_df = read_path(path)
    if intra_ba_df.empty:
        # get_run_logger().warning(f"[{symbol} - {date_str}] - Empty DataFrame. Skipping.")
        return symbol, date_str, False
        
    intraday_dest_path = ba_intraday_dest / f"{symbol}.parquet"
    update_parquet(intra_ba_df, intraday_dest_path, symbol, date_str)
    
    # Process daily data
    daily_ba_df = agg_daily(intra_ba_df)
    daily_dest_path = ba_daily_dest / f"{symbol}.parquet"
    update_parquet(daily_ba_df, daily_dest_path, symbol, date_str)
    
    
    
    return symbol, date_str, True


def get_existing_dates(symbol: str) -> list[str]:
    """Get existing dates for a symbol from daily parquet."""
    daily_dest_path = ba_daily_dest / f"{symbol}.parquet"
    
    if not daily_dest_path.exists() or not is_valid_parquet(daily_dest_path):
        return []
    
    try:
        daily_df = pd.read_parquet(daily_dest_path, columns=['date'])
        return [d if isinstance(d, str) else str(d) for d in list(set(daily_df['date'].values.flatten()))]
    except Exception as e:
        get_run_logger().error(f'{symbol} - Error reading existing daily parquet: {e}')
        return []

# ============================================================================
# PREFECT TASKS
# ============================================================================

@task
def validate_raw_data_update():
    logger = get_run_logger()
    today = pd.Timestamp.now().normalize()
    df = query("select * from sm_stocks;")
    set50_symbols = df[df['IndexName'].str.strip().str.contains('SET50') | df['MarketName'].str.strip().str.contains('SET50')]['SymbolName'].values
    contain_today_data = [validate_today_data_exists(symbol) for symbol in set50_symbols]
    if not any(contain_today_data):
        raise ValueError(f"Raw data not update for {set50_symbols}")
    else:
        logger.info(f"Raw data validated for {today}")

@task
def update_from_path_task(path: Path):
    """Update both intraday and daily data from a single path as a task."""
    process_single_path(path)

@task
def update_from_symbol_task(symbol: str, overwrite: bool = False):
    """Update all data for a single symbol as a task."""
    try:
        # Get symbol paths
        symbol_paths = get_symbol_bidask_paths(raw_bidask_src, symbol)
        if not symbol_paths:
            return
        
        daily_dest_path = ba_daily_dest / f"{symbol}.parquet"
        intraday_dest_path = ba_intraday_dest / f"{symbol}.parquet"
        
        
        # <------ Handle overwrite logic if file is corrupted or overwrite is True ------>
        
        if overwrite:
            daily_dest_path.unlink(missing_ok=True)
            intraday_dest_path.unlink(missing_ok=True)

        # Determine which paths need updating
        if daily_dest_path.exists() and intraday_dest_path.exists():
            if not is_valid_parquet(intraday_dest_path) or not is_valid_parquet(daily_dest_path):
                get_run_logger().warning(f"Re-downloading {symbol} due to corrupt files.")
                intraday_dest_path.unlink()
                daily_dest_path.unlink()
                existed_dates = []
            else:
                existed_dates = get_existing_dates(symbol)
        else:
            existed_dates = []

        date2path = {date_from_path(path): path for path in symbol_paths}
        update_paths = [path for date_str, path in date2path.items() 
                        if date_str not in existed_dates and int(date_str.split("-")[0]) >= 2022]
        
        if not update_paths:
            return
        
        # Process paths sequentially within each symbol
        for path in update_paths:
            try:
                process_single_path(path)
            except Exception as e:
                get_run_logger().error(f"Error processing {path} for {symbol}: {e}")
                continue

        # Finalize parquet files after all updates are complete
        finalize_parquet(daily_dest_path, subset=['date'], sort_by=['date'])
        finalize_parquet(intraday_dest_path, subset=None, sort_by=['date', 'time'])
            
    except Exception as e:
        get_run_logger().error(f'{symbol} - Error in update_from_symbol: {e}')
        raise  # Re-raise to fail this specific symbol task

@flow(retries=6, retry_delay_seconds=60*60*60, task_runner=ThreadPoolTaskRunner(max_workers=4))
def bidask_daily_update_flow(validate_date:bool = True):
    if missing_symbols:
        get_run_logger().info(f"New symbols: {missing_symbols}")

    if validate_date:
        validate_raw_data_update()

    symbols = src_symbols
    if missing_symbols:
        get_run_logger().info(f"New symbols: {missing_symbols}")
    
    symbol_futures = [update_from_symbol_task.submit(sym) for sym in symbols]
    with tqdm(total=len(symbols), desc="Processing symbols") as pbar:
        for future in symbol_futures:
            try:
                future.result()
            except Exception as e:
                get_run_logger().error(f"Symbol processing failed: {e}")
            pbar.update(1)

def bidask_daily_update_flow_deploy():
    file_name = Path(__file__).name
    entry_point = f"{file_name}:daily_update_flow"
    source = bidask_daily_update_flow.from_source(
        source = str(Path(__file__).parent),
        entrypoint = entry_point
    )
    work_pool_name:str = "pipeline_pool"
    cron = "0 12 * * MON-FRI"  # Every weekday at 01:30 UTC

    source.deploy(
        name="bidask_daily_update_flow",
        work_pool_name=work_pool_name,
        cron=cron,
        tags=["bidask", "daily", "ideatrade"]
    )
    

if __name__ == "__main__":
    bidask_daily_update_flow(validate_date=False)

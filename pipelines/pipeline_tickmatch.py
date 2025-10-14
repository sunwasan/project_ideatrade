# Standard library imports
import asyncio
import logging
import os
import sys
from datetime import time, date
from pathlib import Path

# Third-party imports
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv
from prefect import flow, task, get_run_logger
from prefect.task_runners import ConcurrentTaskRunner, ThreadPoolTaskRunner
from tqdm import tqdm
from dotenv import load_dotenv

load_dotenv()
# Directory structure
file_dir = Path(__file__).resolve().parent
ideatrade_dir = file_dir / ".."
deploy_dir = ideatrade_dir / ".."

sys.path.append(str(ideatrade_dir))
sys.path.append(str(deploy_dir))

from utils import is_used_symbol, query


# Data directories
tm_dest = ideatrade_dir / 'data' / 'tickmatch'
tm_daily_dest = tm_dest / 'daily'
tm_intraday_dest = tm_dest / 'intraday'

# Source data configuration
RAW_TICKMATCH_SRC = os.getenv('RAW_TICKMATCH_SRC')
raw_tickmatch_src = Path(RAW_TICKMATCH_SRC)
python_path = os.getenv('PYTHON_PATH')
# Create directories if they don't exist
tm_daily_dest.mkdir(parents=True, exist_ok=True)
tm_intraday_dest.mkdir(parents=True, exist_ok=True)

# Symbol configuration
src_symbols = [sym.name for sym in raw_tickmatch_src.glob("*") if is_used_symbol(sym.name)]
dest_symbols = [path.stem for path in tm_daily_dest.glob("*.parquet")]
dest_symbols = [sym for sym in dest_symbols if is_used_symbol(sym)]
missing_symbols = sorted(list(set(src_symbols) - set(dest_symbols)))

# ============================================================================
# PATH UTILITY FUNCTIONS
# ============================================================================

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

def get_symbol_tickmatch_paths(src_dir: Path, symbol: str) -> list[Path]:
    """Get all tickmatch file paths for a symbol."""
    src_dir = ensure_path(src_dir)
    symbol_dir = src_dir / symbol
    return list(symbol_dir.glob("*.csv")) if symbol_dir.exists() else []

def validate_today_data_exists(symbol: str):
    """Validate that today's date exists in source data for a specific symbol."""
    # today_str = date.today().strftime("%Y-%m-%d")
    yesterday_str = (date.today() - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    symbol_paths = get_symbol_tickmatch_paths(raw_tickmatch_src, symbol)
    dates = [date_from_path(path) for path in symbol_paths]
    return yesterday_str in dates


    

# ============================================================================
# DATA PROCESSING FUNCTIONS
# ============================================================================

def read_path(symbol_raw_path: Path, ato_atc: bool = True) -> pd.DataFrame:
    """Read and process tickmatch data from a CSV file."""
    symbol = symbol_from_path(symbol_raw_path)
    raw_tm = pd.read_csv(symbol_raw_path, encoding='utf-16le', sep='\t', header=None)
    raw_tm.columns = ['time', 'last', 'vol', 'type']
    
    tm_df = (
        raw_tm
        .assign(
            id=lambda df: df['time'].str[-4:].str.strip(),
            time=lambda df: pd.to_datetime(df['time'].str[:-5], format='%Y.%m.%d %H:%M', errors='coerce'),
            last=lambda df: pd.to_numeric(df['last'], errors='coerce'),
            vol=lambda df: pd.to_numeric(df['vol'], errors='coerce'),
            net_val=lambda df: df['last'] * df['vol'],
        )
        .drop_duplicates(subset=['time', 'last', 'vol', 'id'], keep='first')
        .pipe(lambda df: df if ato_atc else remove_ato_atc(df))
        .assign(
            date=lambda df: pd.to_datetime(df['time'].dt.date),
            symbol=symbol,
            net_val=lambda df: np.where(df['type'] == 'SELL', -df['net_val'], df['net_val']),
            net_vol=lambda df: df['vol'] * np.where(df['type'] == 'SELL', -1, 1)
        )
        .round(2)
    )

    sorted_cols = sorted(tm_df.columns, key=lambda col: tm_df[col].dtype)
    return tm_df[sorted_cols]

def remove_ato_atc(raw_tm: pd.DataFrame) -> pd.DataFrame:
    """Remove ATO/ATC times from the data."""
    time_val = raw_tm.time.dt.time
    
    atc_times = time_val.max()
    ato_times = time_val.min()
    ato2_times = raw_tm[raw_tm.time.dt.time > time(13, 0, 0)].time.dt.time.min()
    
    ato_atc_times = pd.concat([pd.Series(ato_times), pd.Series(atc_times), pd.Series(ato2_times)], axis=0)
    
    return raw_tm[~raw_tm.time.dt.time.isin(ato_atc_times)]

def agg_intraday(tm_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate tickmatch data to intraday frequency."""
    aggfunc = {
        "vol": 'sum',
        "net_val": 'sum',
        "net_vol": 'sum',
        'date': 'first'
    }
    
    if 'last' in tm_df.columns:
        aggfunc.update({"last": 'ohlc'})
    else:
        aggfunc.update({
            "open": 'first',
            "high": 'max',
            "low": 'min',
            "close": 'last'
        })
    
    tm_intraday = (
        tm_df.pivot_table(index=['time', 'symbol'], aggfunc=aggfunc)
        .pipe(lambda df: df.set_axis(df.columns.droplevel(0), axis=1) 
              if isinstance(df.columns, pd.MultiIndex) and df.columns.nlevels > 1 else df)
        .reset_index()
        .assign(flow=lambda df: df.groupby("date")['net_vol'].cumsum())
        .dropna()
        .round(2)
    )
    return tm_intraday

def agg_daily(tm_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate tickmatch data to daily frequency."""
    aggfunc = {
        "vol": 'sum',
        "net_val": 'sum',
        "net_vol": 'sum'
    }
    
    tm_df.columns = [col.strip() for col in tm_df.columns.str.lower()]
    if 'last' in tm_df.columns:
        tm_df = agg_intraday(tm_df)
    
    aggfunc.update({
        "open": 'first',
        "high": 'max',
        "low": 'min',
        "close": 'last'
    })
    
    tm_daily = tm_df.pivot_table(index=['date', 'symbol'], aggfunc=aggfunc)
    
    if not all([col in tm_daily.columns for col in ['open', 'high', 'low', 'close']]):
        raise ValueError(f"Columns 'open','high','low','close' not found in tm_daily.columns")
    
    tm_daily.reset_index(inplace=True)
    return tm_daily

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
# DATA RETRIEVAL FUNCTIONS
# ============================================================================

def get_last_intra_tickmatch(symbol: str) -> pd.DataFrame:
    """Get the last intraday tickmatch data from Redis."""
    from redis import Redis
    import json
    import ast
    
    redis_client = Redis(host='localhost', port=6379, db=0)
    redis_key = f'{symbol}:tickmatch'
    redis_value = redis_client.get(redis_key)
    
    if redis_value:
        redis_value = ast.literal_eval(redis_value.decode('utf-8'))
        redis_value = json.loads(redis_value)
        return pd.DataFrame(redis_value)
    return pd.DataFrame()

# ============================================================================
# PROCESSING FUNCTIONS
# ============================================================================

def process_single_path(path: Path) -> tuple[str, str, bool]:
    """Process a single path and return processing results."""
    path = ensure_path(path)
    symbol = symbol_from_path(path)
    date_str = date_from_path(path)
    
    try:
        # Process intraday data
        intra_tm_df = read_path(path)
        intraday_dest_path = tm_intraday_dest / f"{symbol}.parquet"
        update_parquet(intra_tm_df, intraday_dest_path, symbol, date_str)
        
        # Process daily data
        daily_tm_df = agg_daily(intra_tm_df)
        daily_dest_path = tm_daily_dest / f"{symbol}.parquet"
        update_parquet(daily_tm_df, daily_dest_path, symbol, date_str)
        
        get_run_logger().info(f"[{symbol} - {date_str}] - Updated both intraday and daily data.")
        return symbol, date_str, True
        
    except Exception as e:
        get_run_logger().error(f'Error processing {path}: {e}')
        return symbol, date_str, False

def get_existing_dates(symbol: str) -> list[str]:
    """Get existing dates for a symbol from daily parquet."""
    daily_dest_path = tm_daily_dest / f"{symbol}.parquet"
    
    if not daily_dest_path.exists() or not is_valid_parquet(daily_dest_path):
        return []
    
    try:
        daily_df = pd.read_parquet(daily_dest_path, columns=['date'])
        return [d.astype('M8[D]').astype('O').strftime("%Y-%m-%d") 
                for d in list(set(daily_df['date'].values.flatten()))]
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
    # df = query("select * from sm_stocks;")
    # set50_symbols = df[df['IndexName'].str.strip().str.contains('SET50') | df['MarketName'].str.strip().str.contains('SET50')]['SymbolName'].values
    set50_symbols_df = pd.read_csv(ideatrade_dir / 'data' / 'index' / 'set50_list.csv')
    set50_symbols = set50_symbols_df['SymbolName'].values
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
        # Validate today's data exists for this symbol        
        symbol_paths = get_symbol_tickmatch_paths(raw_tickmatch_src, symbol)
        if not symbol_paths:
            return
        
        daily_dest_path = tm_daily_dest / f"{symbol}.parquet"
        intraday_dest_path = tm_intraday_dest / f"{symbol}.parquet"
        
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
            process_single_path(path)

        # Finalize parquet files after all updates are complete
        finalize_parquet(daily_dest_path, subset=['date'], sort_by=['date'])
        finalize_parquet(intraday_dest_path, subset=None, sort_by=['date', 'time'])
            
    except Exception as e:
        get_run_logger().error(f'{symbol} - Error in update_from_symbol: {e}')
        raise  # Re-raise to fail this specific symbol task


@flow(retries=6, retry_delay_seconds =60*60*60, task_runner=ThreadPoolTaskRunner(max_workers=7))
def tickmatch_daily_update_flow(validate_raw: bool = True):
    if missing_symbols:
        get_run_logger().info(f"New symbols: {missing_symbols}")

    if validate_raw:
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




if __name__ == "__main__":
    tickmatch_daily_update_flow(False)
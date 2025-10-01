# ===============================================================================
# Value of Time Pipeline - Enhanced with Error Handling and Prefect Integration
# ===============================================================================

from pathlib import Path
import sys
from warnings import filterwarnings
filterwarnings("ignore")

# Set up logging configuration
import logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(name)s | %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('pipeline_vot.log')
    ]
)

# Core imports
import pandas as pd
import numpy as np
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from scipy.stats import gaussian_kde
from tqdm import tqdm
import pyarrow.parquet as pq

# Prefect imports
from prefect import task, flow, get_run_logger
from prefect.task_runners import ConcurrentTaskRunner

# Path configurations
file_dir = Path(__file__).parent
ideatrade_dir = file_dir.parent
data_dir = ideatrade_dir / "data"
valueoftime_dir = data_dir / "valueoftime"

history_dir = valueoftime_dir / "history"
history_json_dir = history_dir / "json"
history_symbol_dir = history_dir / "symbol"
history_date_dir = history_dir / "date"

history_realtime_outlier_dir = history_dir / "realtime_outlier"
history_temp_dir = history_dir / "temp"

# Ensure directories exist
for directory in [history_dir, history_symbol_dir, history_temp_dir, history_date_dir]:
    directory.mkdir(parents=True, exist_ok=True)

tickmatch_dir = data_dir / "tickmatch"
daily_tm_dir = tickmatch_dir / "daily"
intraday_tm_dir = tickmatch_dir / "intraday"

sys.path.append(str(file_dir))

try:
    from pipeline_tickmatch import agg_intraday
    all_symbols = [sym.stem for sym in intraday_tm_dir.glob("*")] if intraday_tm_dir.exists() else []
except ImportError as e:
    logging.error(f"Failed to import pipeline_tickmatch: {e}")
    all_symbols = []
except Exception as e:
    logging.error(f"Error loading symbols: {e}")
    all_symbols = []
# ===============================================================================
# CORE SCORING FUNCTIONS
# ===============================================================================

def get_score(
    historical_data: np.array,
    prediction_data: np.array,
    bandwidth: float = 0.5,
    window: int = None,
) -> float:
    """Calculate KDE-based anomaly score for prediction data against historical data"""
    logger = logging.getLogger(__name__)
    
    try:
        if window is not None:
            historical_data = historical_data[-window:]

        if len(historical_data) < 2:
            # logger.warning("Insufficient historical data for scoring")
            return np.inf

        kde = gaussian_kde(historical_data)
        kde_score = kde.evaluate(prediction_data)[0] 
        scores = kde.evaluate(historical_data)
        norm = np.linalg.norm(scores)
        
        if norm == 0:
            logger.warning("Zero norm in KDE scores")
            return np.inf
            
        return -kde_score / norm
        
    except Exception as e:
        logger.error(f"Error in get_score: {e}")
        return np.inf

# @task(retries=2)
def calculate_single_score_task(
    hm: str,
    date_val,
    net_val: float,
    historical_data_for_score: np.array,
) -> tuple:
    """Prefect task for calculating a single score with error handling"""
    logger = get_run_logger()
    
    try:
        rolling_time = pd.to_datetime(f'{date_val} {hm}')
        
        if len(historical_data_for_score) == 0:
            # logger.warning(f"No historical data for {hm} on {date_val}")
            return (hm, rolling_time, date_val, net_val, np.inf)
            
        score = get_score(historical_data_for_score, np.array([net_val]))
        return (hm, rolling_time, date_val, net_val, score)
        
    except Exception as e:
        logger.error(f"Error calculating score for {hm} on {date_val}: {e}")
        return (hm, rolling_time, date_val, net_val, np.inf)

def calculate_single_score(
    hm: str,
    date_val,
    net_val: float,
    historical_data_for_score: np.array,
) -> tuple:
    """Non-Prefect version for ThreadPoolExecutor usage"""
    logger = logging.getLogger(__name__)
    
    try:
        rolling_time = pd.to_datetime(f'{date_val} {hm}')
        
        if len(historical_data_for_score) == 0:
            logger.warning(f"No historical data for {hm} on {date_val}")
            return (hm, rolling_time, date_val, net_val, np.inf)
            
        score = get_score(historical_data_for_score, np.array([net_val]))
        return (hm, rolling_time, date_val, net_val, score)
        
    except Exception as e:
        logger.error(f"Error calculating score for {hm} on {date_val}: {e}")
        return (hm, rolling_time, date_val, net_val, np.inf)

# =============================================================================
# DATA PROCESSING FUNCTIONS
# ==============================================================================

@task(retries=2)
def get_intra_tm_task(symbol: str, columns=None):
    """Task to read intraday tickmatch data with error handling"""
    logger = get_run_logger()
    try:
        file_path = intraday_tm_dir / f"{symbol}.parquet"
        if not file_path.exists():
            logger.error(f"Data file not found for symbol {symbol}")
            raise FileNotFoundError(f"No data file for symbol {symbol}")
            
        if columns:
            intra_tm_raw = pd.read_parquet(str(file_path), columns=columns)
        else:
            intra_tm_raw = pd.read_parquet(str(file_path))
        
        if columns and 'time' not in columns:
            return intra_tm_raw
            
        intra_tm_df = agg_intraday(intra_tm_raw)
        
        if 'time' not in intra_tm_df.columns:
            logger.error(f"Time column missing in data for symbol {symbol}")
            raise ValueError(f"Time column missing for symbol {symbol}")
            
        intra_tm_df['rolling_time'] = intra_tm_df['time'] + pd.Timedelta(minutes=1)
        intra_tm_df['h_m'] = intra_tm_df['rolling_time'].dt.strftime('%H:%M')
        
        # Ensure h_m is string type to avoid categorical issues later
        if intra_tm_df['h_m'].dtype.name == 'category':
            intra_tm_df['h_m'] = intra_tm_df['h_m'].astype(str)
            
        intra_tm_df.rename(columns={'close': 'last'}, inplace=True)
        logger.info(f"Successfully loaded {len(intra_tm_df)} records for symbol {symbol}")
        return intra_tm_df
        
    except Exception as e:
        logger.error(f"Error reading intraday data for symbol {symbol}: {e}")
        raise

@task(retries=1)
def save_temp_results_task(symbol: str, results: list, batch_id: int):
    """Task to save temporary results to avoid RAM overflow"""
    logger = get_run_logger()
    try:
        if not results:
            logger.warning(f"No results to save for symbol {symbol}, batch {batch_id}")
            return None
            
        temp_dir = history_temp_dir / symbol
        temp_dir.mkdir(parents=True, exist_ok=True)
        
        temp_df = pd.DataFrame(results, columns=['h_m','rolling_time', 'date', 'net_val', 'score'])
        temp_path = temp_dir / f"batch_{batch_id}.parquet"
        temp_df.to_parquet(temp_path, index=False)
        logger.info(f"Saved temp batch {batch_id} for symbol {symbol} ({len(results)} records)")
        return temp_path
    except Exception as e:
        logger.error(f"Error saving temp results for symbol {symbol}, batch {batch_id}: {e}")
        return None

@task(retries=1)
def load_and_merge_temp_results_task(symbol: str):
    """Task to load all temp results and merge them"""
    logger = get_run_logger()
    try:
        temp_dir = history_temp_dir / symbol
        if not temp_dir.exists():
            logger.info(f"No temp directory found for symbol {symbol}")
            return pd.DataFrame()
        
        temp_files = list(temp_dir.glob("batch_*.parquet"))
        if not temp_files:
            logger.info(f"No temp files found for symbol {symbol}")
            return pd.DataFrame()
        
        dfs = []
        for temp_file in temp_files:
            try:
                df = pd.read_parquet(temp_file)
                # Convert any categorical columns to string immediately
                for col in df.columns:
                    if df[col].dtype.name == 'category':
                        df[col] = df[col].astype(str)
                dfs.append(df)
            except Exception as e:
                logger.error(f"Error reading temp file {temp_file}: {e}")
                continue
        
        if not dfs:
            logger.warning(f"No valid temp files could be loaded for symbol {symbol}")
            return pd.DataFrame()
            
        merged_df = pd.concat(dfs, ignore_index=True)
        
        # Ensure all categorical columns are converted to strings
        for col in merged_df.columns:
            if merged_df[col].dtype.name == 'category':
                merged_df[col] = merged_df[col].astype(str)
                
        logger.info(f"Merged {len(temp_files)} temp files for symbol {symbol} ({len(merged_df)} total records)")
        return merged_df
        
    except Exception as e:
        logger.error(f"Error loading temp results for symbol {symbol}: {e}")
        return pd.DataFrame()

@task(retries=1)
def cleanup_temp_files_task(symbol: str):
    """Task to clean up temporary files after processing"""
    logger = get_run_logger()
    try:
        temp_dir = history_temp_dir / symbol
        if temp_dir.exists():
            import shutil
            shutil.rmtree(temp_dir)
            logger.info(f"Cleaned up temp files for symbol {symbol}")
            return True
    except Exception as e:
        logger.error(f"Error cleaning up temp files for symbol {symbol}: {e}")
        return False

@task(retries=2)
def save_symbol_pq_task(symbol: str, res_df: pd.DataFrame):
    """Task to save final symbol data"""
    logger = get_run_logger()
    try:
        if res_df.empty:
            logger.warning(f"Empty DataFrame provided for symbol {symbol}")
            return False
            
        symbol_dest = history_symbol_dir
        symbol_dest.mkdir(parents=True, exist_ok=True)
        res_df = res_df.sort_values(by=['rolling_time']).reset_index(drop=True)
        res_df.to_parquet(symbol_dest / f"{symbol}.parquet", index=False)
        logger.info(f"Successfully saved {len(res_df)} records for symbol {symbol}")
        return True
    except Exception as e:
        logger.error(f"Error saving data for symbol {symbol}: {e}")
        return False

@task
def create_pivot_tables_task(intra_tm_df: pd.DataFrame):
    """Task to create pivot tables from intraday data"""
    logger = get_run_logger()
    try:
        if intra_tm_df.empty:
            logger.warning("Empty DataFrame provided for pivot tables")
            return pd.DataFrame(), pd.DataFrame()
        
        # Ensure h_m column is string to avoid categorical issues
        if 'h_m' in intra_tm_df.columns and intra_tm_df['h_m'].dtype.name == 'category':
            intra_tm_df['h_m'] = intra_tm_df['h_m'].astype(str)
            
        intra_tm_pvot_vol = intra_tm_df.pivot_table(
            index='date', columns='h_m', values='net_val', aggfunc='sum'
        ).fillna(0)
        
        intra_tm_pvot_close = intra_tm_df.pivot_table(
            index='date', columns='h_m', values='last', aggfunc='last'
        ).fillna(method='ffill', axis=1)
        
        intra_tm_pvot_close = intra_tm_pvot_close.dropna(axis=1)
        intra_tm_pvot_vol = intra_tm_pvot_vol[intra_tm_pvot_close.columns]
        intra_tm_pvot_vol.index = pd.to_datetime(intra_tm_pvot_vol.index)
        intra_tm_pvot_close.index = pd.to_datetime(intra_tm_pvot_close.index)
        
        # Convert column names to strings to avoid categorical issues
        intra_tm_pvot_vol.columns = intra_tm_pvot_vol.columns.astype(str)
        intra_tm_pvot_close.columns = intra_tm_pvot_close.columns.astype(str)
        
        logger.info(f"Created pivot tables with {len(intra_tm_pvot_vol)} dates and {len(intra_tm_pvot_vol.columns)} time slots")
        return intra_tm_pvot_vol, intra_tm_pvot_close
        
    except Exception as e:
        logger.error(f"Error creating pivot tables: {e}")
        return pd.DataFrame(), pd.DataFrame()

@task
def get_update_date_task(symbol: str):
    """Task to determine which dates need to be updated"""
    logger = get_run_logger()
    try:
        dest_path = history_symbol_dir / f"{symbol}.parquet"
        
        # Get raw dates from intraday data
        raw_data = get_intra_tm_task(symbol, ['date'])
        if raw_data.empty:
            logger.warning(f"No raw data found for symbol {symbol}")
            return set()
            
        raw_date = raw_data['date'].dt.date.unique()
        
        if not dest_path.exists():
            update_date = set(raw_date)
            logger.info(f"New symbol {symbol}: {len(update_date)} dates to process")
        else:
            try:
                exist_df = pd.read_parquet(dest_path, columns=['date'])
                exist_date = pd.to_datetime(exist_df['date'], errors='coerce').dropna().dt.date.unique()
                update_date = set(raw_date) - set(exist_date)
                logger.info(f"Symbol {symbol}: {len(update_date)} new dates to process")
            except Exception as e:
                logger.warning(f"Error reading existing data for {symbol}, treating as new: {e}")
                update_date = set(raw_date)
                
        return update_date
        
    except Exception as e:
        logger.error(f"Error determining update dates for symbol {symbol}: {e}")
        return set()

# Non-task versions for backward compatibility
def get_intra_tm(symbol: str, columns=None):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        file_path = intraday_tm_dir / f"{symbol}.parquet"
        if not file_path.exists():
            logger.error(f"Data file not found for symbol {symbol}")
            raise FileNotFoundError(f"No data file for symbol {symbol}")
            
        if columns:
            intra_tm_raw = pd.read_parquet(str(file_path), columns=columns)
        else:
            intra_tm_raw = pd.read_parquet(str(file_path))
        
        if columns and 'time' not in columns:
            return intra_tm_raw
            
        intra_tm_df = agg_intraday(intra_tm_raw)
        intra_tm_df['rolling_time'] = intra_tm_df['time'] + pd.Timedelta(minutes=1)
        if 'time' in intra_tm_df.columns:
            intra_tm_df['h_m'] = intra_tm_df['rolling_time'].dt.strftime('%H:%M')
        return intra_tm_df
    except Exception as e:
        logger.error(f"Error reading intraday data for symbol {symbol}: {e}")
        raise

def save_temp_results(symbol: str, results: list, batch_id: int):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        temp_dir = history_temp_dir / symbol
        temp_dir.mkdir(parents=True, exist_ok=True)
        
        temp_df = pd.DataFrame(results, columns=['h_m','rolling_time', 'date', 'net_val', 'score'])
        temp_path = temp_dir / f"batch_{batch_id}.parquet"
        temp_df.to_parquet(temp_path, index=False)
        logger.info(f"Saved temp batch {batch_id} for symbol {symbol}")
        return temp_path
    except Exception as e:
        logger.error(f"Error saving temp results for symbol {symbol}, batch {batch_id}: {e}")
        raise

def load_and_merge_temp_results(symbol: str):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        temp_dir = history_temp_dir / symbol
        if not temp_dir.exists():
            return pd.DataFrame()
        
        temp_files = list(temp_dir.glob("batch_*.parquet"))
        if not temp_files:
            return pd.DataFrame()
        
        dfs = []
        for temp_file in temp_files:
            df = pd.read_parquet(temp_file)
            dfs.append(df)
        
        merged_df = pd.concat(dfs, ignore_index=True)
        logger.info(f"Merged {len(temp_files)} temp files for symbol {symbol}")
        return merged_df
    except Exception as e:
        logger.error(f"Error loading temp results for symbol {symbol}: {e}")
        return pd.DataFrame()

def cleanup_temp_files(symbol: str):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        temp_dir = history_temp_dir / symbol
        if temp_dir.exists():
            import shutil
            shutil.rmtree(temp_dir)
            logger.info(f"Cleaned up temp files for symbol {symbol}")
    except Exception as e:
        logger.error(f"Error cleaning up temp files for symbol {symbol}: {e}")

def save_symbol_pq(symbol: str, res_df: pd.DataFrame):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        symbol_dest = history_symbol_dir
        symbol_dest.mkdir(parents=True, exist_ok=True)
        res_df = res_df.sort_values(by=['rolling_time']).reset_index(drop=True)
        res_df.to_parquet(symbol_dest / f"{symbol}.parquet", index=False)
        logger.info(f"Successfully saved data for symbol {symbol}")
    except Exception as e:
        logger.error(f"Error saving data for symbol {symbol}: {e}")
        raise

def create_pivot_tables(intra_tm_df: pd.DataFrame):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        intra_tm_pvot_vol = intra_tm_df.pivot_table(index='date', columns='h_m', values='net_val', aggfunc='sum').fillna(0)
        intra_tm_pvot_close = intra_tm_df.pivot_table(index='date', columns='h_m', values='last', aggfunc='last').fillna(method='ffill', axis=1)
        intra_tm_pvot_close = intra_tm_pvot_close.dropna(axis=1)
        intra_tm_pvot_vol = intra_tm_pvot_vol[intra_tm_pvot_close.columns]
        intra_tm_pvot_vol.index = pd.to_datetime(intra_tm_pvot_vol.index)
        return intra_tm_pvot_vol, intra_tm_pvot_close
    except Exception as e:
        logger.error(f"Error creating pivot tables: {e}")
        return pd.DataFrame(), pd.DataFrame()

def get_update_date(symbol: str):
    """Non-task version for direct calls"""
    logger = logging.getLogger(__name__)
    try:
        dest_path = history_symbol_dir / f"{symbol}.parquet"
        raw_date = get_intra_tm(symbol, ['date'])['date'].dt.date.unique()
        if not dest_path.exists():
            update_date = set(raw_date)
        else:
            exist_date = pd.read_parquet(dest_path, columns=['date'])
            exist_date = pd.to_datetime(exist_date['date'], format='%Y-%m-%d', errors='coerce').dropna().dt.date.unique()
            update_date = set(raw_date) - set(exist_date)
        return update_date
    except Exception as e:
        logger.error(f"Error determining update dates for symbol {symbol}: {e}")
        return set()


# ===============================================================================
# MAIN PROCESSING FUNCTIONS - PREFECT TASKS
# ===============================================================================

@task(retries=1)
def process_symbol_batches(
    symbol: str, 
    tasks_args: list, 
    thread_pool_size: int = 5, 
    batch_size: int = 1000
):
    """Process symbol data in batches and save temporary results"""
    logger = get_run_logger()
    
    try:
        batch_id = 0
        temp_files = []
        
        for i in range(0, len(tasks_args), batch_size):
            batch_args = tasks_args[i:i+batch_size]
            batch_results = []
            
            logger.info(f"Processing batch {batch_id} for symbol {symbol} ({len(batch_args)} tasks)")
            
            # Process batch scores
            for args in batch_args:
                try:
                    result = calculate_single_score_task(*args)
                    batch_results.append(result)
                except Exception as e:
                    logger.error(f"Error in score calculation for {symbol}: {e}")
                    continue
            
            # Save batch results temporarily
            if batch_results:
                temp_path = save_temp_results_task(symbol, batch_results, batch_id)
                if temp_path:
                    temp_files.append(temp_path)
                batch_id += 1
        
        logger.info(f"Completed processing {batch_id} batches for symbol {symbol}")
        return temp_files
        
    except Exception as e:
        logger.error(f"Error processing batches for symbol {symbol}: {e}")
        return []

@task(retries=2)
def prepare_symbol_tasks(symbol: str):
    """Prepare task arguments for symbol processing"""
    logger = get_run_logger()
    
    try:
        # Get update dates
        update_date = get_update_date_task(symbol)
        if not update_date:
            # logger.info(f"No dates to update for symbol {symbol}")
            return []
        
        # Load and process data
        intra_tm_df = get_intra_tm_task(symbol)
        if intra_tm_df.empty:
            logger.warning(f"No intraday data found for symbol {symbol}")
            # return []
            
        intra_tm_pvot_vol, intra_tm_pvot_close = create_pivot_tables_task(intra_tm_df)
        if intra_tm_pvot_vol.empty:
            # logger.warning(f"No pivot data created for symbol {symbol}")
            return []
        
        tasks_args = []
        dates_processed = 0
        dates_skipped = 0
        
        for date in update_date:
            try:
                date = pd.to_datetime(date)
                
                if date not in intra_tm_pvot_vol.index:
                    logger.warning(f"Date {date} not found in data for symbol {symbol}, skipping")
                    dates_skipped += 1
                    continue

                dt_tm = intra_tm_pvot_vol[intra_tm_pvot_vol.index == date].T
                valid_hm = dt_tm[dt_tm[date] != 0].index.tolist()
                
                for hm in valid_hm:
                    try:
                        series = intra_tm_pvot_vol[hm]
                        tm = series[series != 0].reset_index().rename(columns={hm: 'net_val'})
                        hist_data = tm[tm['date'] < date]['net_val'].values
                        
                        if len(tm[tm['date'] == date]['net_val'].values) == 0:
                            continue
                            
                        pred_value = tm[tm['date'] == date]['net_val'].values[0]
                        tasks_args.append((hm, date, pred_value, hist_data))
                        
                    except Exception as e:
                        logger.warning(f"Error preparing hm {hm} for date {date} in symbol {symbol}: {e}")
                        continue
                
                dates_processed += 1
                        
            except Exception as e:
                logger.error(f"Error preparing date {date} for symbol {symbol}: {e}")
                dates_skipped += 1
                continue
        
        logger.info(f"Symbol {symbol}: prepared {len(tasks_args)} tasks from {dates_processed} dates ({dates_skipped} dates skipped)")
        return tasks_args, intra_tm_pvot_close
        
    except Exception as e:
        logger.error(f"Error preparing tasks for symbol {symbol}: {e}")
        return [], pd.DataFrame()

@task(retries=2)
def finalize_symbol_processing(symbol: str, temp_files: list, intra_tm_pvot_close: pd.DataFrame):
    """Finalize symbol processing by merging temp results and saving"""
    logger = get_run_logger()
    
    try:
        if not temp_files:
            logger.warning(f"No temp files to process for symbol {symbol}")
            cleanup_temp_files_task(symbol)
            return pd.DataFrame()
        
        # Load and merge all temporary results
        merged_results_df = load_and_merge_temp_results_task(symbol)
        if merged_results_df.empty:
            logger.warning(f"No merged results for symbol {symbol}")
            cleanup_temp_files_task(symbol)
            return pd.DataFrame()
        
        # Convert categorical columns to string early to avoid issues
        
        # Prepare close data for merging
        close_df = intra_tm_pvot_close.reset_index().melt(
            id_vars=['date'],
            var_name='h_m',
            value_name='close'
        )
        
        # Force convert all potentially problematic columns to strings
        logger.info(f"Converting data types for symbol {symbol}")
        
        # Convert h_m columns to string in both DataFrames (additional safety)
        if 'h_m' in merged_results_df.columns:
            merged_results_df['h_m'] = merged_results_df['h_m'].astype(str)
        if 'h_m' in close_df.columns:
            close_df['h_m'] = close_df['h_m'].astype(str)
        
        # Ensure date columns are datetime
        merged_results_df['date'] = pd.to_datetime(merged_results_df['date'])
        close_df['date'] = pd.to_datetime(close_df['date'])
        
        # Additional safety: reset any categorical indexes/columns and convert to regular index
        close_df = close_df.reset_index(drop=True)
        merged_results_df = merged_results_df.reset_index(drop=True)
        
        
        # Merge with close data
        res_df = merged_results_df.merge(close_df, on=['date', 'h_m'], how='left')
        res_df['date'] = res_df['date'].dt.date
        res_df.rename(columns={'close': 'last'}, inplace=True)

        # Select and order columns
        columns = ['date', 'rolling_time', 'h_m', 'net_val', 'last', 'score']
        res_df = res_df[columns]
        
        # Merge with existing data if exists
        dest_path = history_symbol_dir / f"{symbol}.parquet"
        if dest_path.exists():
            try:
                existing_df = pd.read_parquet(dest_path)
                res_df = pd.concat([existing_df, res_df], ignore_index=True)
                res_df = res_df.drop_duplicates(subset=['date', 'rolling_time', 'h_m'])
            except Exception as e:
                logger.warning(f"Error loading existing data for {symbol}, proceeding with new data only: {e}")
        
        # Final data preparation
        res_df['date'] = pd.to_datetime(res_df['date'], errors='coerce')
        res_df['rolling_time'] = pd.to_datetime(res_df['rolling_time'], errors='coerce')
        res_df.replace([np.inf, -np.inf], np.nan, inplace=True)
        res_df.dropna(inplace=True)
        res_df = res_df.sort_values(by=['date', 'rolling_time']).reset_index(drop=True)
        res_df['date'] = res_df['date'].astype('datetime64[ns]')
        
        # Save final results
        success = save_symbol_pq_task(symbol, res_df)
        if success:
            logger.info(f"Successfully finalized processing for symbol {symbol} ({len(res_df)} records)")
        
        # Cleanup temp files
        cleanup_temp_files_task(symbol)
        return res_df if success else pd.DataFrame()
        
    except Exception as e:
        logger.error(f"Error finalizing processing for symbol {symbol}: {e}")
        cleanup_temp_files_task(symbol)
        return pd.DataFrame()

@task(retries=1)
def update_single_symbol_task(symbol: str, thread_pool_size: int = 5, batch_size: int = 1000):
    """Update a single symbol using Prefect tasks"""
    logger = get_run_logger()
    
    try:
        logger.info(f"Starting processing for symbol: {symbol}")
        
        # Prepare tasks and data
        result = prepare_symbol_tasks(symbol)
        if len(result) != 2:
            logger.warning(f"Failed to prepare tasks for symbol {symbol}")
            return pd.DataFrame()
            
        tasks_args, intra_tm_pvot_close = result
        
        if not tasks_args:
            logger.info(f"No tasks to process for symbol {symbol}")
            return pd.DataFrame()
        
        # Process batches
        temp_files = process_symbol_batches(symbol, tasks_args, thread_pool_size, batch_size)
        
        # Finalize processing
        final_df = finalize_symbol_processing(symbol, temp_files, intra_tm_pvot_close)
        
        json_loaded = load_json_sym(symbol)
        if json_loaded:
            logger.info(f"Loaded JSON for symbol {symbol}")
        else:
            logger.warning(f"Failed to load JSON for symbol {symbol}")
            
        if not final_df.empty:
            logger.info(f"Successfully completed processing for symbol {symbol}")
        else:
            logger.warning(f"No final results for symbol {symbol}")
            
        return final_df
        
    except Exception as e:
        logger.error(f"Critical error processing symbol {symbol}: {e}")
        cleanup_temp_files_task(symbol)
        return pd.DataFrame()

@flow(task_runner=ConcurrentTaskRunner(max_workers=4))
def update_multiple_symbols_flow(
    symbols: list, 
    thread_pool_size: int = 5, 
    batch_size: int = 1000,
    max_concurrent_symbols: int = 3
):
    """Update multiple symbols using Prefect flow with concurrent processing"""
    logger = get_run_logger()
    
    logger.info(f"Starting flow to process {len(symbols)} symbols")
    results = {}
    
    # Process symbols in chunks to avoid overwhelming the system
    for i in range(0, len(symbols), max_concurrent_symbols):
        symbol_chunk = symbols[i:i+max_concurrent_symbols]
        logger.info(f"Processing symbol chunk: {symbol_chunk}")
        
        # Submit tasks for current chunk
        futures = []
        for symbol in symbol_chunk:
            try:
                future = update_single_symbol_task.submit(symbol, thread_pool_size, batch_size)
                futures.append((symbol, future))
            except Exception as e:
                logger.error(f"Error submitting task for symbol {symbol}: {e}")
                results[symbol] = pd.DataFrame()
                continue
        
        # Wait for chunk to complete
        for symbol, future in futures:
            try:
                result_df = future.result()
                results[symbol] = result_df
                logger.info(f"Completed symbol {symbol}")
            except Exception as e:
                logger.error(f"Error getting result for symbol {symbol}: {e}")
                results[symbol] = pd.DataFrame()
                # Ensure cleanup even on error
                try:
                    cleanup_temp_files_task(symbol)
                except:
                    pass
    
    # Summary
    successful_symbols = [s for s, df in results.items() if not df.empty]
    failed_symbols = [s for s, df in results.items() if df.empty]
    
    logger.info(f"Flow completed. Successful: {len(successful_symbols)}, Failed: {len(failed_symbols)}")
    if failed_symbols:
        logger.warning(f"Failed symbols: {failed_symbols}")
    
    return results

# ===============================================================================
# DATE-BASED SEPARATION FLOW
import duckdb        
def combine_date_from_all_sym(date):
    all_dfs = []
    all_paths = history_date_dir.glob("*.parquet")
    for path in tqdm(all_paths):
        try:
            schema = pq.read_schema(path)
            date_type = schema.field('date').type
            
            # pick correct filter value depending on column type
            if str(date_type) == "string":
                filter_val = date.strftime("%Y-%m-%d %H:%M:%S")
            else:
                filter_val = date.to_pydatetime()

            df = pd.read_parquet(path, filters=[('date', '=', filter_val)])
            
            df['date'] = pd.to_datetime(df['date'])
            df.replace([np.inf, -np.inf], np.nan, inplace=True)
            df.dropna(inplace=True)
            if not df.empty:
                all_dfs.append(df)

        except Exception as e:
            print(f"Error reading {path}: {e}")
    
    if all_dfs:
        combined_df = pd.concat(all_dfs, ignore_index=True)
        return combined_df
    
    return pd.DataFrame()


@task
def combine_and_save_date(date):
    combined_df = combine_date_from_all_sym(date)
    if not combined_df.empty:
        date_str = date.strftime("%Y-%m-%d")
        out_path = history_date_dir / f"{date_str}.parquet"
        combined_df.to_parquet(out_path, index=False, engine='pyarrow')
        logger = get_run_logger()
        logger.info(f"Saved combined data for {date_str} with {len(combined_df)} records")
    else:
        logger = get_run_logger()
        logger.warning(f"No data to save for {date.strftime('%Y-%m-%d')}")
        return
    
@flow(task_runner=ConcurrentTaskRunner(max_workers=4))
def seperate_by_date_flow():
    con = duckdb.connect(database=':memory:')

    dates = con.execute(f"""
                SELECT DISTINCT date
                FROM read_parquet('{history_symbol_dir}/*.parquet')
                """).fetchdf()
    dates_list = dates.sort_values(by='date')['date'].astype("datetime64[ns]").tolist()

    futures = []
    for date in dates_list:
        future = combine_and_save_date.submit(date)
        futures.append((date, future))

    for date, future in tqdm(futures):
        try:
            future.result()
        except Exception as e:
            logger = get_run_logger()
            logger.error(f"Error processing date {date}: {e}")
        

# ===============================================================================
import json
@task
def get_symbol_json(symbol:str):
    path = history_symbol_dir / f"{symbol}.parquet"
    vot_df = pd.read_parquet(path, columns = ['h_m', 'net_val'])
    time2val = vot_df.groupby('h_m')['net_val'].apply(list).to_dict()
    json_out_path = history_json_dir / f"{symbol}.json"
    with open(json_out_path, 'w') as f:
        json.dump(time2val, f)
        
@flow(task_runner=ConcurrentTaskRunner(max_workers=4))
def export_all_symbols_to_json_flow(symbols:list):
    futures = []
    for symbol in symbols:
        future = get_symbol_json.submit(symbol)
        futures.append((symbol, future))

    for symbol, future in tqdm(futures):
        try:
            future.result()
        except Exception as e:
            logger = get_run_logger()
            logger.error(f"Error exporting symbol {symbol} to JSON: {e}")


# ===============================================================================
# MAIN EXECUTION
# ===============================================================================


def update_symbols(max_concurrent_symbols=3, thread_pool_size=5, batch_size=500):
   # Run the Prefect flow
    logger = logging.getLogger(__name__)
    
    if not all_symbols:
        logger.error("No symbols found to process. Check data directory and imports.")
        sys.exit(1)
    
    logger.info(f"Starting pipeline for {len(all_symbols)} symbols")
    
    try:
        # Run the Prefect flow
        results = update_multiple_symbols_flow(
            symbols=all_symbols,  # Process first 10 symbols for testing
            thread_pool_size= thread_pool_size,
            batch_size=batch_size,
            max_concurrent_symbols=max_concurrent_symbols
        )
        
        # Log summary
        successful = [s for s, df in results.items() if not df.empty]
        failed = [s for s, df in results.items() if df.empty]
        
        logger.info(f"Pipeline completed:")
        logger.info(f"  - Successful: {len(successful)} symbols")
        logger.info(f"  - Failed: {len(failed)} symbols")
        
        if failed:
            logger.warning(f"Failed symbols: {failed}")
            
    except Exception as e:
        logger.error(f"Critical error in pipeline execution: {e}")
        sys.exit(1)



def load_json_sym(symbol: str):
    """Load symbol data and export to JSON format"""
    logger = logging.getLogger(__name__)
    
    try:
        # Ensure JSON directory exists
        history_json_dir.mkdir(parents=True, exist_ok=True)
        
        # Load processed VOT data from symbol directory
        symbol_path = history_symbol_dir / f"{symbol}.parquet"
        
        if not symbol_path.exists():
            logger.warning(f"No processed data found for symbol {symbol}")
            return False
            
        # Read only required columns for efficiency
        vot_df = pd.read_parquet(symbol_path, columns=['h_m', 'net_val'])
        
        if vot_df.empty:
            logger.warning(f"Empty data for symbol {symbol}")
            return False
        
        # Group by time and create dictionary
        time2val = vot_df.groupby('h_m')['net_val'].apply(list).to_dict()
        
        # Save to JSON
        json_dest_path = history_json_dir / f"{symbol}.json"
        with open(json_dest_path, 'w') as f:
            json.dump(time2val, f)
            
        logger.info(f"Successfully exported {symbol} to JSON ({len(time2val)} time slots)")
        return True
        
    except Exception as e:
        logger.error(f"Error exporting symbol {symbol} to JSON: {e}")
        return False

# def export_symbols_to_json(symbols_list: list = None, use_multiprocessing: bool = False, max_workers: int = 4):
    # """Export multiple symbols to JSON format"""
    # logger = logging.getLogger(__name__)
    
    # # Use all available symbols if none specified
    # if symbols_list is None:
    #     symbols_list = all_symbols
        
    # if not symbols_list:
    #     logger.error("No symbols available for JSON export")
    #     return
        
    # logger.info(f"Starting JSON export for {len(symbols_list)} symbols")
    
    # if use_multiprocessing:
    #     from multiprocessing import Pool
    #     with Pool(max_workers) as p:
    #         results = list(tqdm(
    #             p.imap(load_json_sym, symbols_list), 
    #             total=len(symbols_list),
    #             desc="Exporting to JSON"
    #         ))
    # else:
    #     results = []
    #     for symbol in tqdm(symbols_list, desc="Exporting to JSON"):
    #         result = load_json_sym(symbol)
    #         results.append(result)
    
    # successful = sum(results)
    # logger.info(f"JSON export completed: {successful}/{len(symbols_list)} symbols successful")

if __name__ == "__main__":
    update_symbols(max_concurrent_symbols=6, thread_pool_size=5, batch_size=500)
from tqdm import tqdm
import pandas as pd
from multiprocessing import Pool
import pyarrow.parquet as pq
import logging
import sys
from pathlib import Path
from prefect import task, flow, get_run_logger
import os
from dotenv import load_dotenv
from prefect.task_runners import ConcurrentTaskRunner
from tqdm import tqdm
import numpy as np
import pandas_ta as ta

load_dotenv()

file_dir = Path(__file__).resolve().parent

project_dir = file_dir / ".."
data_dir = project_dir / "data"
workspace_dir = project_dir / ".."

sys.path.append(str(project_dir))
sys.path.append(str(file_dir))



from utils import query
from datetime import datetime, timedelta
from tvDatafeed import TvDatafeed, Interval


import warnings

warnings.filterwarnings("ignore")
tv = TvDatafeed()

RAW_TICKMATCH_SRC = os.getenv("RAW_TICKMATCH_SRC")
# PROJECT_DIR = os.getenv("PROJECT_DIR")
# DAILY_TM_DIR = os.path.join(PROJECT_DIR, 'data', 'tickmatch', 'daily')
# DAILY_BA_DIR = os.path.join(PROJECT_DIR, 'data', 'bidask', 'daily')

DAILY_TM_DIR =  os.path.join(file_dir, '..', 'data', "tickmatch", "daily")
DAILY_BA_DIR =  os.path.join(file_dir, '..', 'data', "bidask", "daily")
INDEX_DEST_DIR = os.path.join(file_dir, '..', 'data', "index")
# INDEX_DEST_DIR = os.path.join(PROJECT_DIR, 'data', 'ideatrade', 'index')
daily_tm_dir = Path(DAILY_TM_DIR)
daily_ba_dir = Path(DAILY_BA_DIR)
index_dir = Path(INDEX_DEST_DIR)
raw_tm_src = Path(RAW_TICKMATCH_SRC)

os.makedirs(INDEX_DEST_DIR, exist_ok=True)

CREDENTIAL_DIR = os.getenv("CREDENTIAL_DIR", str(project_dir / "credentials"))

    
def get_stocks_df():
    stock_df = query("select * from sm_stocks;")
    return stock_df

@task(retries=5, retry_delay_seconds=3)
def update_set50_list():
    import requests 
    import json 

    with open(f'{CREDENTIAL_DIR}/set_cookies.json') as f:
        cookies = json.load(f)
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.3',
            "referer" : "https://www.set.or.th/en/market/index/set50"
        }
        
    session = requests.Session()
    session.cookies.update(cookies)
    session.headers.update(headers)

    url = "https://www.set.or.th/api/set/index/set50/composition?lang=th"
    res = session.get(url)
    res.raise_for_status()
    s50_json = res.json()
    compos = s50_json.get("composition").get("stockInfos")
    compos_df = pd.DataFrame(compos)
    compos_df['IndexName'] = "SET50"
    compos_df = compos_df.rename(columns={'symbol':'SymbolName'})
    compos_df.to_csv(f"{INDEX_DEST_DIR}/set50_list.csv", index=False)

def get_index_symbols(index:str) -> list[str]:
    if index == "SET50":
        stock_df = pd.read_csv(f"{INDEX_DEST_DIR}/set50_list.csv")
        index_symbols = stock_df['SymbolName'].values
    else:
        stock_df = get_stocks_df()
        index_symbols = stock_df.loc[
            stock_df['IndexName'].str.strip().str.contains(index) | stock_df['MarketName'].str.strip().str.contains(index)
            , 'SymbolName'].values    
    return list(index_symbols)


def get_lst_mt_date() -> str:
    mt_dates = set()
    for symbol in get_index_symbols("SET50"):
        files = list((raw_tm_src / symbol).glob("**/*"))
        if files:
            mt_dates.add(max(files).name)
    return max(mt_dates).split(".csv")[0].replace('.',"-")

@task
def query_market_summary():
    sm_summary_df = query("SELECT * FROM sm_market_summary;")
    sm_summary_df.columns = [col.lower().strip() for col in sm_summary_df.columns]
    sm_summary_df['datetime'] = pd.to_datetime(sm_summary_df['datetime'], errors='coerce')
    sm_summary_df = sm_summary_df.dropna()
    sm_summary_df['foreign'] = sm_summary_df['tfexforeign'].cumsum()
    sm_summary_df['individual'] = sm_summary_df['tfexindividual'].cumsum()
    sm_summary_df['institution'] = sm_summary_df['tfexinstitution'].cumsum()
    sm_summary_df['turnoveinstitution'] = sm_summary_df['turnoverinstitution'].cumsum()
    sm_summary_df['turnoverforeign'] = sm_summary_df['turnoverforeign'].cumsum()
    sm_summary_df['turnoverindividual'] = sm_summary_df['turnoverindividual'].cumsum()
    sm_summary_df.set_index("datetime", inplace=True)
    sm_summary_df.sort_index(inplace=True)
    sm_summary_df.reset_index(names='date', inplace=True)
    sm_summary_df['date'] = pd.to_datetime(sm_summary_df['date'])
    sm_summary_df = sm_summary_df.round(2)
    return sm_summary_df



@flow(retries=5, retry_delay_seconds=60 * 30)
def load_market_summary(validate_date:bool=True):
    dest_dir = data_dir / "index"
    dest_dir.mkdir(parents=True, exist_ok=True)

    sm_summary_df = query_market_summary()
    dates =  sm_summary_df['date'].dt.strftime("%Y-%m-%d").values.tolist()
    
    sm_summary_df.to_csv(dest_dir / "SET50_flow.csv")
    
    yesterday = datetime.now() - timedelta(days=1)
    today = datetime.now()
    today_is_monday = today.weekday() == 0
    if yesterday.strftime("%Y-%m-%d") not in dates and validate_date and not today_is_monday:
        raise ValueError(f"Missing market summary for yesterday {yesterday.strftime('%Y-%m-%d')}")


# Charts

@task(retries=5, retry_delay_seconds=5)
def get_index_price(
    index:str,
    n_bars:int = 1_000
    ) -> pd.DataFrame:
    index_str:str = index.lower().strip()
    
    if index_str == "set50":
        df =  tv.get_hist(symbol='SET50', exchange='SET', interval= Interval.in_daily, n_bars=n_bars)
    elif index_str == 'set100':
        df = tv.get_hist(symbol='SET100', exchange='SET', interval= Interval.in_daily, n_bars=n_bars)
    elif index_str == "mai":
        df = tv.get_hist(symbol='MAI', exchange='SET', interval= Interval.in_daily, n_bars=n_bars)
    else:
        raise ValueError(f"Unknown index: {index}")
    
    if df.empty:
        raise ValueError(f"No data returned for index: {index}")
    return df

def get_index_close(index:str):
    index_ohlc = get_index_price(index)
    index_close = index_ohlc.copy()
    index_close.index = index_close.index.date
    index_close.index.name = 'date'
    index_close = index_close[['close']]
    return index_close

# @task
# def get_bidask_df(symbols: list[str], validate: bool = True) -> pd.DataFrame:
#     bidask_paths = [daily_ba_dir / f'{f}.parquet' for f in symbols]

#     # Filter out paths that do not exist
#     bidask_paths = [f for f in bidask_paths if f.exists()]

#     # Extract symbols from the file paths
#     bidask_symbols = [f.stem for f in bidask_paths]

#     # Read the Parquet files into DataFrames
#     bidask_dfs = [pd.read_parquet(f) for f in bidask_paths]

#     # Insert the 'symbol' column into each DataFrame
#     for sym, df in zip(bidask_symbols, bidask_dfs):
#         if 'symbol' not in df.columns:
#             df.insert(loc=0, column='symbol', value=sym)
            
#     bidask_df = pd.concat(bidask_dfs)
#     bidask = bidask_df.pivot_table(index=['date'], values = ['all_sig','bid_sig', 'ask_sig'], aggfunc='sum')
#     yesterday = datetime.now() - timedelta(days=1)
#     if not yesterday.strftime('%Y-%m-%d') in bidask.index and validate:
#         raise ValueError(f"Missing bidask for yesterday {yesterday.strftime('%Y-%m-%d')}")
#     return bidask

@task
def get_flow_symbols_df(symbols: list[str], validate_date:bool=True) -> pd.DataFrame:

    paths = [daily_tm_dir / f'{f}.parquet' for f in symbols]
    paths = [f for f in paths if f.exists()]

    # Extract symbols from the file paths
    symbols = [f.stem for f in paths]

    # Read the Parquet files into DataFrames
    flow_dfs = []
    for p in paths:
        df = pd.read_parquet(p)
        flow_dfs.append(df)

    flow_df = pd.concat(flow_dfs)
    flow_df = flow_df.rename(columns = {'net_val' : 'flow', 'vol':'volume'})

    dates = flow_df['date'].dt.strftime('%Y-%m-%d').values
    yesterday = datetime.now() - timedelta(days=1)
    today_is_monday = datetime.now().weekday() == 0
    if not yesterday.strftime('%Y-%m-%d') in dates and validate_date and not today_is_monday: 
        raise ValueError(f"Warning: Missing tickmatch for yesterday {yesterday.strftime('%Y-%m-%d')}")
    
    return flow_df

@task
def compute_marketbet(flow_symbols:pd.DataFrame, index_close:pd.DataFrame):
    flow_symbols = flow_symbols[['date', 'symbol', 'close', 'volume']]
    flow_symbols['close(t-1)'] = flow_symbols.groupby('symbol')['close'].shift(1)
    flow_symbols['close(t-1)-close'] = flow_symbols.groupby('symbol')['close(t-1)'].diff()
    flow_symbols['type'] = np.where(
        flow_symbols['close(t-1)-close'] > 0, 
        'advances', 
        np.where(flow_symbols['close(t-1)-close'] < 0, 'declines', None)  # Use None instead of None
    ).astype(object)

    flow_symbols['n'] = 1
    flow_symbols.dropna(inplace=True)

    pvot_flow_symbols = flow_symbols.pivot_table(index='date', columns='type', values='n', aggfunc='sum')
    pvot_flow_symbols['ana'] = (pvot_flow_symbols['advances'] - pvot_flow_symbols['declines']) / (pvot_flow_symbols['advances'] + pvot_flow_symbols['declines'])

    pvot_flow_symbols['ema19'] = ta.ema(pvot_flow_symbols['ana'],19 )   
    pvot_flow_symbols['ema39'] = ta.ema(pvot_flow_symbols['ana'],39 )   
    pvot_flow_symbols['mo'] = pvot_flow_symbols['ema39'] - pvot_flow_symbols['ema19']
    mo = pvot_flow_symbols['mo']
    pvot_flow_symbols['step1'] = np.where(mo > 0,1,np.where(mo<0,-1,0))


    pvot_vol = flow_symbols.pivot_table(index='date', columns='type', values= 'volume')
    pvot_vol['anva'] = (pvot_vol['advances'] - pvot_vol['declines']) / (pvot_vol['advances'] + pvot_vol['declines'])

    pvot_vol['ema19'] = ta.ema(pvot_vol['anva'],19 )   
    pvot_vol['ema39'] = ta.ema(pvot_vol['anva'],39 )   
    pvot_vol['mvo'] = pvot_vol['ema19'] - pvot_vol['ema39']
    mvo = pvot_vol['mvo']
    pvot_vol['step2'] = np.where(mvo > 0,1,np.where(mvo<0,-1,0))

    highlow = index_close.copy()
    highlow['nh_1yr'] = highlow['close'].rolling(window=260).max()
    highlow['nl_1yr'] = highlow['close'].rolling(window=260).min()

    highlow['nh_1q'] = highlow['close'].rolling(window=65).max()
    highlow['nl_1q'] = highlow['close'].rolling(window=65).min()

    highlow['nh_1m'] = highlow['close'].rolling(window=20).max()
    highlow['nl_1m'] = highlow['close'].rolling(window=20).min()
    def compared_high_low(nh,nl):
        output = 0
        if nh - nl > 0:
            output = 1
        elif nh - nl < 0 :
            output = -1
        else: pass
        return output

    highlow['step3'] = highlow.apply(lambda x : compared_high_low(x['nh_1yr'], x['nl_1yr']), axis=1)
    highlow['step4'] = highlow.apply(lambda x : compared_high_low(x['nh_1q'], x['nl_1q']), axis=1)
    highlow['step5'] = highlow.apply(lambda x : compared_high_low(x['nh_1m'], x['nl_1m']), axis=1)

    pvot_ratio = flow_symbols.merge(pd.DataFrame(flow_symbols.groupby("symbol")['volume'].shift()).rename(columns={'volume':'volume(t-1)'}), left_index=True, right_index=True)
    pvot_ratio['vol_up'] = np.where(pvot_ratio['volume'] > pvot_ratio['volume(t-1)'], 1,0)
    pvot_ratio = pvot_ratio.pivot_table(index='date', columns='type', values='vol_up', aggfunc='sum')
    pvot_ratio['ratio'] = pvot_ratio['advances'] /( pvot_ratio['declines'] + pvot_ratio['advances'] + 1)
    ratio = pvot_ratio['ratio']
    pvot_ratio['step6'] = np.where(ratio > 0.5, 1, np.where(ratio < 0.5, -1,0))
    macd = index_close.copy()
    macd = pd.DataFrame(ta.macd(macd['close']).iloc[:,0])
    macd['step7'] = np.where(macd['MACD_12_26_9'] > 0 ,1, np.where(macd['MACD_12_26_9'] < 0 , -1,0))
    macd_result = {}  # Dictionary to store MACD results for each symbol

    # Assuming 'flow_symbols' is your DataFrame containing the data
    for symbol, group in flow_symbols.groupby('symbol'):
        # Compute MACD for each group
        try:
            macd_result[symbol] = ta.macd(group['close'])
        except:
            pass

    # macd_result = flow_symbols.groupby(['symbol']).apply(lambda x: ta.macd(x['close']))
    macd_result = pd.concat(macd_result).reset_index(level=0, names='symbol')
    macd_result['type'] =  np.where(macd_result['MACD_12_26_9'] > macd_result['MACDs_12_26_9'], 'sigp' ,np.where(macd_result['MACD_12_26_9'] < macd_result['MACDs_12_26_9'],'sign',None))
    macd_result['n'] = 1

    macd_result = macd_result.reset_index().merge(flow_symbols['date'], left_index=True, right_index=True).pivot_table(index='date', columns = 'type', values='n', aggfunc='sum')
    macd_result['step8'] = np.where(macd_result['sigp'] > macd_result['sign'], 1, np.where(macd_result['sigp'] < macd_result['sign'], -1,0))


    rsi = pd.DataFrame(flow_symbols.groupby('symbol').apply(lambda x: ta.rsi(x['close'])))
    rsi = rsi.reset_index().merge(flow_symbols['date'], left_on='level_1', right_index=True)
    rsi.rename(columns= {0:'RSI_14'}, inplace=True)
    rsi_val = rsi['RSI_14']
    rsi['type'] = np.where(rsi_val > 50, 'rsip', np.where(rsi_val < 50 , 'rsin', None))
    rsi['n'] = 1
    rsi  = rsi.pivot_table(index='date', columns='type', values='n', aggfunc='sum')
    pos , neg = rsi['rsip'], rsi['rsin']
    rsi['step9'] = np.where(pos > neg, 1 , np.where(pos < neg , -1 ,  0))


    golden = pd.DataFrame(flow_symbols.groupby('symbol').apply(lambda x: ta.ema(x['close'], 89)))
    golden.columns = ['ema89']
    golden = golden.reset_index().merge(flow_symbols[['date','close']], left_on='level_1', right_index=True)
    ema = golden['ema89']
    close = golden['close']
    golden['type'] = np.where(ema > close  , 'pos', np.where(ema < close, 'neg', None))
    golden['n'] = 1
    golden = golden.pivot_table(index='date', columns='type', values='n', aggfunc='sum')

    pos , neg = golden['pos'], golden['neg']
    golden['step10'] = np.where(pos > neg, 1 , np.where(pos < neg , -1 ,  0))
    pvot_hl = pvot_flow_symbols.merge(highlow, left_index=True, right_index=True)

    all_df = [pvot_flow_symbols, pvot_vol, highlow, macd_result, rsi, golden, macd, pvot_ratio]

    for df in all_df:
        df.index = pd.to_datetime(df.index)
    mktb = pd.concat([pvot_hl, pvot_vol ,macd_result, rsi, golden, macd, pvot_ratio], axis=1)
    step_columns = mktb.columns[mktb.columns.str.contains("step")]

    # Sum the values across columns for each row
    mktb['signal'] = mktb[step_columns].sum(axis=1)
    return mktb

@task
def get_index_data(index:str, validate_date:bool=True):
    symbols = get_index_symbols(index)
    
    
    
    flow_symbols =  get_flow_symbols_df(symbols, validate_date=validate_date)
    # bidask = get_bidask_df(symbols, validate=validate)
    index_close = get_index_close(index)
    
    marketbet = compute_marketbet(flow_symbols, index_close)

    flow = flow_symbols.pivot_table(index=['date'], values=['flow'], aggfunc='sum')
    flow.index = flow.index.date
    flow.index.name = 'date'
    flow['flow_accum'] = flow['flow'].cumsum()
    
    flow.index = pd.to_datetime(flow.index)
    # bidask.index = pd.to_datetime(bidask.index)
    index_close.index = pd.to_datetime(index_close.index)

    index_data = flow.merge(index_close, left_index=True, right_index=True)
                # .merge(bidask, left_index=True, right_index=True)
    index_data = index_data.dropna(subset = 'flow').ffill()
    index_data = index_data.merge(marketbet.drop(columns = 'close'), left_index=True, right_index=True)
    index_data = index_data.reset_index()
    index_data.insert(loc=0, column='symbol', value=index)
    return index_data

@task(retries=3, retry_delay_seconds=60*30)
def load_index_data(index:str, validate_date:bool=True):
    try:
        index_data = get_index_data(index, validate_date=validate_date)
        index_data.drop_duplicates(subset='date',inplace=True)
        index_data.to_csv(os.path.join(INDEX_DEST_DIR, index + '.csv'), index=False)
        

        today_is_monday = datetime.now().weekday() == 0
        if not today_is_monday and validate_date:
            try:
                lst_mt_date = get_lst_mt_date()
            except Exception as e:
                raise ValueError(f"Error getting last mt date: {e}")
            lst_mt_date_dt = pd.to_datetime(lst_mt_date)      
            if not lst_mt_date_dt in index_data.date.values:
                raise ValueError(f"Missing index data for {lst_mt_date_dt}")
    except Exception as e:
        raise ValueError(f"Error loading index data for {index}: {e}")

@flow
def load_index_flow(indexes: list[str] = ["SET50", "SET100", "MAI"], validate_date:bool=True):
    futures = []
    for index in indexes:
        future = load_index_data.submit(index, validate_date=validate_date)
        futures.append(future)
        
    [r.result() for r in tqdm(futures)]        
    
@task
def update_market_summary(validate_date: bool = False):
    mksum = query("select * from sm_market_summary where DATE(DateTime) >= '2022-01-01';")
    mksum['DateTime'] = pd.to_datetime(mksum['DateTime'])
    mksum['Foreign'] = mksum['TFEXForeign'].cumsum()
    mksum['Individual'] = mksum['TFEXIndividual'].cumsum()
    mksum['Institution'] = mksum['TFEXInstitution'].cumsum()
    mksum['TurnOverInstitution'] = mksum['TurnOverInstitution'].cumsum()
    mksum['TurnOverForeign'] = mksum['TurnOverForeign'].cumsum()
    mksum['TurnOverIndividual'] = mksum['TurnOverIndividual'].cumsum()
    mksum.set_index("DateTime", inplace=True)
    mksum.sort_index(inplace=True)
    mksum.reset_index(names='date', inplace=True)
    mksum.columns = mksum.columns.str.lower()
    mksum['date'] = pd.to_datetime(mksum['date'])
    mksum.to_csv(os.path.join(INDEX_DEST_DIR, 'SET50_flow.csv'), index=False)
    yesterday = datetime.now() - timedelta(1)
    yesterday = yesterday.strftime('%Y-%m-%d')
    
    cur_time = datetime.now().strftime('%Y-%m-%d')
    mksum['date'] = pd.to_datetime(mksum['date']).dt.strftime("%Y-%m-%d")
    today_is_monday = datetime.now().weekday() == 0
    if validate_date and not today_is_monday:
        if yesterday not in mksum['date'].values:
            logging.error(f"sm_market_summary is not updated at {cur_time}")
            raise Exception(f"sm_market_summary is not updated at {cur_time}")
        
    logging.info(f"sm_market_summary is updated at {cur_time}")
    
@flow
def index_daily_update_flow(validate_date:bool=True):
    update_set50_list()
    load_market_summary(validate_date=validate_date)
    load_index_flow(validate_date=validate_date)
    update_market_summary(validate_date=validate_date)
    


def index_daily_update_flow_deploy():
    file_name = Path(__file__).name
    entry_point = f"{file_name}:index_daily_update_flow"
    source = index_daily_update_flow.from_source(
        source = str(Path(__file__).parent),
        entrypoint = entry_point
    )
    work_pool_name:str = "pipeline_pool"
    cron = "30 1 * * MON-FRI"  # Every weekday at 01:30 UTC

    source.deploy(
        name="index_daily_update_flow",
        work_pool_name=work_pool_name,
        cron=cron,
        tags=["index", "daily", "ideatrade"]
    )
    
if __name__ == "__main__":
    index_daily_update_flow(False)




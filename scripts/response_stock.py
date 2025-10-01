from datetime import datetime
import pandas as pd 
import numpy as np 
import os
import sys 
from prefect import task, flow
from dotenv import load_dotenv

load_dotenv()
from pathlib import Path

import warnings 
warnings.filterwarnings("ignore")

file_dir =  Path(__file__).parent

sys.path.append(str(file_dir))

RAW_REALTIME_TICKMATCH_SRC = os.getenv("RAW_REALTIME_TICKMATCH_SRC")

# PROJECT_DIR = os.getenv('PROJECT_DIR')
# if PROJECT_DIR not in sys.path:
#     sys.path.append(PROJECT_DIR)
    
data_dir = os.path.join(file_dir, "..", 'data')

pipeline_dir = file_dir / '..' / "pipelines"
sys.path.append(str(pipeline_dir))

REPORT_DIR = os.path.join(data_dir, 'report')
TICKMATCH_DIR = os.path.join(data_dir, 'tickmatch')
BIDASK_DIR = os.path.join(data_dir, 'bidask')

from pipeline_tickmatch import read_path as tm_read
from pipeline_tickmatch import  agg_daily as tm_agg_daily
from pipeline_bidask import agg_daily as ba_agg_daily
from pipeline_bidask import read_path as ba_read  


RAW_REALTIME_BIDASK_SRC = os.getenv("RAW_REALTIME_BIDASK_SRC")


def main(og_symbol:str):
    
    if og_symbol == 'COM7':
        symbol = 'COM7_'
    else:
        symbol = og_symbol

    tm_df = load_tickmatch(symbol)

    out_short_df = load_outstanding_short(og_symbol)
    shortsell_df = load_shortsell(og_symbol)
    sym_246, sym_59 = load_report(og_symbol)

    if not sym_59.empty:
        try:
            sym_59 = tm_df[['date']].merge(sym_59, how='left', on='date').ffill().bfill()
            sym_59 = sym_59.drop(columns = sym_59.set_index("date").sum(axis=0)[sym_59.set_index("date").sum(axis=0) == 0].index)
        except Exception as e:
            sym_59 = pd.DataFrame()
    if not sym_246.empty:
        try:
            sym_246 = tm_df[['date']].merge(sym_246, how='outer', on='date').ffill().bfill()
            sym_246 = tm_df[['date']].merge(sym_246, how='left', on='date').ffill().bfill()
            sym_246 = sym_246.drop(columns = sym_246.set_index("date").sum(axis=0)[sym_246.set_index("date").sum(axis=0) == 0].index)
        except Exception as e:
            sym_246 = pd.DataFrame()
            
    # Load bidask
    ba_df = load_bidask(symbol)
    if not ba_df.empty:
        res_bidask = [prep_json(ba_df, 'bidavg'), prep_json(ba_df,'askavg'), prep_json(ba_df, 'bidvol'), prep_json(ba_df, 'askvol')]
        res_swap = prep_json(ba_df,'swap', 'all_sig')
        ba_df = align_start_date(ba_df, tm_df)
    else:
        res_bidask = [ {'bidavg': []}, {'askavg': []}, {'bidvol': []}, {'askvol': []}]
        res_swap = {'swap': []}


    shortsell_df = align_start_date(shortsell_df, tm_df)
    out_short_df = align_start_date(out_short_df, tm_df)
    
    res_flow_accum = prep_json(tm_df, 'flow_accum', 'net_val_accum')
    res_close = prep_json(tm_df, 'price', 'close')
    res_open = prep_json(tm_df, 'open')
    res_high = prep_json(tm_df, 'high')
    res_low = prep_json(tm_df, 'low')


    try:
        res_short = prep_json(shortsell_df,'short',  '%short')
        res_outstanding_short = prep_json(out_short_df,'outstanding_short', 'local+ndvr')
    except Exception as e:
        res_short = {'short': []}
        res_outstanding_short = {'outstanding_short': []}

    res_all_59 = [prep_json(sym_59, col) for col in sym_59.columns[1:].tolist()]
    res_all_59 = [list(i.values())[0] for i in res_all_59]
    if not sym_59.empty:
        name_59 = sym_59.columns.tolist()
    else:
        name_59 = []
        
    res_all_246 = [prep_json(sym_246, col) for col in sym_246.columns[1:].tolist()]
    res_all_246 = [list(i.values())[0] for i in res_all_246]
    if not sym_246.empty:
        name_246 = sym_246.columns.tolist()
    else:
        name_246 = []
    
    res = {
        **res_close,
        **res_open,
        **res_high,
        **res_low,
        **res_flow_accum,
        'bidask': res_bidask,
        'all_59': res_all_59,
        'all_246': res_all_246,
        'name_59': name_59,
        'name_246': name_246,
        **res_swap,
        **res_short,
        **res_outstanding_short        
    }
    return res

  
def load_outstanding_short(symbol:str) -> pd.DataFrame:
    used_col = ['date', 'symbol', 'local+ndvr']
    try:  
        outstanding_short = pd.read_csv(os.path.join(REPORT_DIR, 'outstanding_short.csv'), parse_dates=['date'])
        outstanding_short['symbol'] = outstanding_short['symbol'].str.strip().str.upper()
        outstanding_short = outstanding_short[outstanding_short['symbol'] == symbol.upper().strip()]
        outstanding_short['local+ndvr'] = outstanding_short['local+ndvr'].astype(float)

        outstanding_short = outstanding_short.sort_values('date')\
            .drop_duplicates(subset=['date', 'symbol'], keep='last')\
            .dropna(subset=['date'])

        outstanding_short = outstanding_short[used_col].reset_index(drop=True)
        
    except Exception as e:
        print(e)
        outstanding_short = pd.DataFrame()
    return outstanding_short

def load_report(symbol:str):
    
    path_59 = os.path.join(REPORT_DIR, '59_2.csv')
    path_246 = os.path.join(REPORT_DIR, '246_2.csv')
    
    def load_246(symbol:str):

        data_246 = pd.read_csv(path_246 , parse_dates=['date'])

        # data_246['date'] = pd.to_datetime(data_246['date'])
        data_246 = data_246[data_246['date'].dt.year >= 2022]

        # ---------------------------- Filter only symbol ---------------------------- #

        sym_246 = data_246[data_246['symbol'] == symbol]
        sym_246.columns = sym_246.columns.str.lower()
        sym_246 = sym_246.rename(columns = {'name_acquirer/seller' : 'name', 'behind_got/for_sale' : 'after', 'before_got/for_sale' : 'before'})

        sym_246 = sym_246[['date','name', 'before', 'after']]
        sym_246['date'] = pd.to_datetime(sym_246['date'])

        # -------------------- Separate before & after transaction ------------------- #

        pvot_246 = sym_246.pivot_table(index = 'date', columns = 'name', values = ['before', 'after'], aggfunc = 'first')


        # ----------------------------- After transaction ---------------------------- #
        after_246 = pvot_246['after'].copy()

        first_date = after_246.index[0]
        previous_date = first_date - pd.DateOffset(days=1)
        after_246.loc[previous_date, :] = None

        after_246 = after_246.sort_index()
        # ---------------------------- Before transaction ---------------------------- #
        before_246 = pvot_246['before'].copy()
        before_246.index = before_246.index - pd.DateOffset(days=1)
        before_hold = before_246[after_246.columns]
        # ---------------------------------- concat ---------------------------------- #

        sym_246 = pd.concat([before_hold, after_246]).sort_index().ffill().fillna(0).drop_duplicates()
        sym_246.index = pd.to_datetime(sym_246.index).date
        sym_246 = sym_246.reset_index(names='date')
        return sym_246
    
    def load_59(symbol:str):
        data_59 = pd.read_csv(path_59 , parse_dates=['date'])
        data_59.columns = data_59.columns.str.lower()
        cond = data_59['stock'] == symbol
        sym_59 = data_59[cond]
        sym_59['value'] = np.where(sym_59['type'] == 'ขาย', sym_59['value'] * -1, sym_59['value'])
        sym_59 = sym_59.pivot_table(index='date', columns='name', values='value').cumsum().ffill().reset_index()
        sym_59.fillna(0, inplace=True)
        sym_59['date'] = pd.to_datetime(sym_59['date'], format='mixed').dt.date
        
        return sym_59
    try:
        sym_246 = load_246(symbol)
    except Exception as e:
        sym_246 = pd.DataFrame()
        
    try:
        sym_59 = load_59(symbol)
    except Exception as e:
        sym_59 = pd.DataFrame()

    return sym_246, sym_59

def load_shortsell(symbol:str):
    try:
        short = pd.read_csv(os.path.join(REPORT_DIR, 'shortsell.csv'), parse_dates=['date'])
        short['date'] = short['date'].dt.date
        short= short.replace('-',0)
        short['%short'] = short['%short'].astype(float)
        short= short[['date','symbol','%short']].fillna(0)
        short['symbol'] = short['symbol'].str.strip().str.upper()
        short = short[short['symbol'] == symbol.upper().strip()]
    except Exception as e:
        short = pd.DataFrame()
    return short



def get_today_tm(symbol):
    raw_tm_src = Path(RAW_REALTIME_TICKMATCH_SRC) / symbol
    realtime_tm_paths = sorted(raw_tm_src.glob("*"))
    realtime_tm_path = realtime_tm_paths[-1]
    # realtime_tm_paths = os.listdir(os.path.join(RAW_REALTIME_TICKMATCH_SRC, symbol))
    # print(realtime_tm_path)
    # realtime_tm_path = os.path.join(RAW_REALTIME_TICKMATCH_SRC, symbol, realtime_tm_paths[-1])
    tm_now = tm_read(realtime_tm_path)\
        .pipe(tm_agg_daily)
    return tm_now

def load_tickmatch(symbol:str):
    try:
        tm_path = os.path.join(TICKMATCH_DIR, 'daily', f'{symbol}.parquet')
        tm_df = pd.read_parquet(tm_path).drop_duplicates('date', keep='last')
        try:
            tm_now = get_today_tm(symbol)
            if tm_now['date'].dt.date.iloc[0] != tm_df['date'].dt.date.iloc[-1]:
                tm_df = pd.concat([tm_df, tm_now])
        except Exception as e:
            pass
        
        tm_df['date'] = pd.to_datetime(tm_df['date']).dt.date
        tm_df = tm_df.drop_duplicates('date', keep='last')
        
        if 'time' in tm_df.columns:
            tm_df.drop_duplicates('time', keep='last', inplace=True)
        
        tm_df['net_val_accum'] = tm_df['net_vol'].rolling(21).sum()
        tm_df.dropna(subset=['net_val_accum'], inplace=True)
     
        
    except Exception as e:
        tm_df = pd.DataFrame()
    return tm_df


def get_today_ba(symbol:str):
    realtime_ba_paths = os.listdir(os.path.join(RAW_REALTIME_BIDASK_SRC, symbol))
    realtime_ba_path = os.path.join(RAW_REALTIME_BIDASK_SRC, symbol, realtime_ba_paths[-1])
    ba_now = ba_read(realtime_ba_path)\
        .pipe(ba_agg_daily)
    return ba_now

def load_bidask(symbol:str):
    

    
    try:
        ba_path = os.path.join(BIDASK_DIR, 'daily', f'{symbol}.parquet')
        ba_df = pd.read_parquet(ba_path)
        try:
            ba_now = get_today_ba(symbol)
            ba_df = pd.concat([ba_df, ba_now])
        except Exception as e:
            pass
        
        
        ba_df['date'] = pd.to_datetime(ba_df['date']).dt.date
    except Exception as e:
        ba_df = pd.DataFrame()
    return ba_df

def align_start_date(df:pd.DataFrame, ref_df:pd.DataFrame) -> pd.DataFrame:
    """ 
    Aligns the start date of a dataframe to the start date of the flow data.
    """
    if not df.empty:
        df['date'] = pd.to_datetime(df['date'])
        ref_df['date'] = pd.to_datetime(ref_df['date'])
                
        df = ref_df[['date']].merge(df, how='left', on='date')
        df.ffill(inplace=True)
        df.fillna(0, inplace=True)

        df.sort_values('date', inplace=True)
        df.drop_duplicates('date', keep='last', inplace=True)
        
        df['date'] = df['date'].dt.date
        ref_df['date'] = ref_df['date'].dt.date
    return df

def prep_json(df, name:str, col:str=None, id_col:str='date'):
    if not col:
        col = name
    df = df.rename(columns={id_col: 'time', col: 'value'})
    df.drop_duplicates(subset=['time'], keep='last', inplace=True)
    df.dropna(inplace=True)
    df['time'] = df['time'].astype(str)
    df = df[['time', 'value']].to_dict(orient='records')
    return {name: df}


# if __name__ == "__main__":
#     # r = load_outstanding_short("COM7")
#     r = load_shortsell("COM7")
#     print(r)
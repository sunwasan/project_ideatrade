import pandas as pd 
import numpy as np 
import os
import sys 
import json
import ast
from dotenv import load_dotenv
load_dotenv()
from pathlib import Path
# PROJECT_DIR = os.getenv('PROJECT_DIR')
# if PROJECT_DIR not in sys.path:
#     sys.path.append(PROJECT_DIR)
    
    
file_dir  = Path(__file__).resolve().parent
sys.path.append(str(file_dir))   

import re
from datetime import datetime
import warnings
warnings.filterwarnings("ignore")

DATA_DIR = os.path.join(file_dir, "..", 'data')
# IDEATRADE1_DIR = os.path.join(DATA_DIR, 'ideatrade')
REPORT_DIR = os.path.join(DATA_DIR, 'report')
TICKMATCH_DIR = os.path.join(DATA_DIR, 'tickmatch')
BIDASK_DIR = os.path.join(DATA_DIR, 'bidask')
INDEX_DIR = os.path.join(DATA_DIR, 'index')



import redis 

redis_host = redis.Redis(host='localhost', port=6379, db=0)

def main(index):
    if index.upper() == 'S50':
        index = 'SET50'
    elif index.upper() == 'S100':
        index = 'SET100'


        
    ind_data = load_prep_index_data(index)

    #Temp remove
    err_date = ['2023-07-31', '2023-08-02', '2025-03-28']
    err_ind = ind_data[ind_data['date'].astype(str).isin(err_date)].index
    ind_data.drop(err_ind, inplace=True)

    mkbt = prep_response_index(ind_data, 'signal')
    flow = prep_response_index(ind_data, 'flow_accum')
    # swap = prep_response_index(ind_data, 'all_sig')


    last = []
    if index.upper() == 'SET50':
        s50_data = get_set50_chart(ind_data['date'].dt.strftime('%Y-%m-%d').unique())
        s50_ind = s50_data['s50_ind']
        s50_last = s50_data['s50_last']
        last.append(s50_last) 
    else:
        last.append(prep_response_index(ind_data,'close')) 
        s50_ind = []
    

    res = {
                'price':last,
                'mkbt':mkbt,
                'flow':flow,
                'swap':[], 
                'index':index, 
                's50_ind': s50_ind,   
                'transac':[[],[],[],[]],
                'ba':[[],[],[],[]],
                'tm':[[],[],[],[]],
                'short':[[],[],[],[]],
                
                }
    
    return res


def prep_response(df, name:str, col:str=None, id_col:str='date'):
    if not col:
        col = name
    df.rename(columns={id_col: 'time'}, inplace=True)
    df[id_col] = df[id_col].astype(str)
    df = df[[id_col, col]].to_dict(orient='records')
    return {name: df}

def load_all_data():
    try:
        s50_list = os.listdir(os.path.join(TICKMATCH_DIR, 'daily'))
        s50_list = [sym.split('.')[0] for sym in s50_list if re.match(r'^S50[H|M|U|Z]\d\d$', sym.split('.')[0])]
    except FileNotFoundError:
        print("SET50 list not found.")
        return
    try:
        mksum = pd.read_csv(f"{INDEX_DIR}/SET50_flow.csv")
    except FileNotFoundError:
        print("SET50 flow not found.")
        return
    try:
        ba_s50_data = pd.concat([pd.read_parquet(f"{BIDASK_DIR}/daily/{sym}.parquet") for sym in s50_list if os.path.exists(f"{BIDASK_DIR}/daily/{sym}.parquet")], axis=0)
    except FileNotFoundError:
        print("SET50 bidask not found.")
        return

    try:

        flow_full = pd.concat([pd.read_parquet(f"{TICKMATCH_DIR}/daily/{sym}.parquet") for sym in s50_list], axis=0)
        flow_full['date'] = pd.to_datetime(flow_full['date'], format='mixed')
        flow_full = flow_full[flow_full['date'].dt.year >= 2022]
    except FileNotFoundError:
        print("SET50 Eq flow not found.")
        return
    # Convert dates to datetime objects
    for df in [mksum, ba_s50_data,flow_full,  ba_s50_data]:
        df['date'] = pd.to_datetime(df['date'], format='mixed')
    
    return {'mksum': mksum, 'ba_s50_data': ba_s50_data, 'swap_s50_data': ba_s50_data, 'flow_full': flow_full}

def s50_now() -> tuple:
    """
    Retrieves the current price and flow for the S50 series.

    Returns:
        tuple: A tuple containing the current price and flow.
    """
    def identify_series(date: pd.Timestamp = pd.Timestamp.now()):
        series_month_dict = {
            "H": [1,2,3],
            "M": [4,5,6],
            "U": [7,8,9],
            "Z": [10,11,12]
        }
        month = date.month
        year = date.year
        for series, months in series_month_dict.items():
            if month in months:
                return f"S50{series}{str(year)[-2:]}"
        
    flow_dir = os.path.join(TICKMATCH_DIR, 'daily')

    s50_pattern = r"S50[HMUZ]\d\d$"
    try:
        s50_future = [f.split(".")[0] for f in os.listdir(flow_dir) if re.match(s50_pattern, f.split(".")[0])]
        
        s50_dfs= []
        for s50 in s50_future:
            try:
                df = pd.DataFrame(ast.literal_eval(json.loads(redis_host.get(f"{s50}:tickmatch"))))
                s50_dfs.append(df)
            except Exception as e:
                continue
            
        s50_flow = pd.concat(s50_dfs)
    except Exception as e:
        print(e)
        return False
    if s50_flow.empty:
        return False

    s50_flow['date'] = pd.to_datetime(s50_flow['time']).dt.date
    # ------------------------------- Current Flow ------------------------------- #
    current_flow = s50_flow.pivot_table(index='date', values='flow', aggfunc='sum')['flow'].values[0]
    # ------------------------------- Current Price ------------------------------ #
    current_series = identify_series()  
    current_series_df = s50_flow[s50_flow['symbol'] == current_series]
    current_price = current_series_df['last'].tail(1).values[0]

    return current_price, current_flow



def load_prep_index_data(index): 
    ind_data = pd.read_csv(f"{INDEX_DIR}/{index}.csv")
    ind_data = ind_data[ind_data['symbol'] == index]
    ind_data['date'] = pd.to_datetime(ind_data['date'], format = 'mixed')
    ind_data = ind_data.sort_values('date')
    ind_data.replace(0,np.nan, inplace=True)
    ind_data.ffill(inplace=True)
    ind_data.fillna(0,inplace=True)

    return ind_data


def prep_swap(all_swap_df:pd.DataFrame) -> pd.DataFrame:
    all_sig = all_swap_df[['date','all_sig']].pivot_table(index='date', values='all_sig', aggfunc='sum').reset_index()
    # swap_s50_data = all_swap_df.pivot_table(index='date', columns='type', values='sig', aggfunc='sum').reset_index().merge(all_sig, on='date')
    return all_sig

def load_s50_price():
    s50_price = pd.read_csv(f'{INDEX_DIR}/SET50.csv')
    s50_price = s50_price.drop_duplicates(subset='date', keep='last')
    s50_price.sort_values('date', inplace=True)
    s50_price = s50_price[['date', 'close']].set_index('date')
    s50_price.index = pd.to_datetime(s50_price.index)
    s50_price['close'] = s50_price['close'].astype(float)
    
    return s50_price  

def load_midtrend(price):
    s50_price = price.copy()

    def load_outstanding():
        outstanding_short = pd.read_csv(f'{REPORT_DIR}/outstanding_short.csv')\
            .drop(columns='outstandingper')

        outstanding_short.drop_duplicates(subset=['date', 'symbol'], keep='last', inplace=True)
        outstanding_short['date'] = pd.to_datetime(outstanding_short['date'], errors='coerce')
        outstanding_short['local+ndvr'] = pd.to_numeric(outstanding_short['local+ndvr'], errors='coerce')
        outstanding_short.dropna(subset=['local+ndvr'], inplace=True)
        outstanding_short['local+ndvr'] = outstanding_short['local+ndvr'] * -1
        outstanding_short.rename(columns={'local+ndvr': 'outstandingper'}, inplace=True)
        outstanding_short = outstanding_short[['date', 'symbol', 'outstandingper']]
        return outstanding_short

    if 'date' in s50_price.columns:
        s50_price = s50_price.set_index('date')
        
    outstanding_short = load_outstanding()
    
    outstanding_pvot = outstanding_short.pivot_table(index='date',  values='outstandingper', aggfunc='sum')
    mid_trend = s50_price.merge(outstanding_pvot, left_index=True, right_index=True, how='left').ffill().fillna(1)
    mid_trend = mid_trend.drop(columns = 'close')
    mid_trend.rename(columns = {'outstandingper': 'close'}, inplace=True)
    return mid_trend


def prep_response_index(df,value_col:str, date_col:str = 'date') -> list:
    _df = df.copy()
    _df.rename(columns = {date_col:'time', value_col:'value'}, inplace = True)
    # if _df['time'].dtype != 'O':
    #     _df['time'] = _df['time'].astype(str)
    
    _df['time'] = pd.to_datetime(_df['time']).dt.strftime('%Y-%m-%d') 
    _df['time'] = _df['time'].astype(str) + 'T00:00:00'
        
    return _df[['time', 'value']].to_dict(orient='records')    

def get_set50_chart(dates:list):
    all_data = load_all_data()
    # print(all_data)
    mksum = all_data['mksum']
    # ba_s50_data = all_data['ba_s50_data']
    ba_s50_data = []
    # swap_s50_data = all_data['swap_s50_data']
    swap_s50_data = []
    flow_full = all_data['flow_full']

    price = load_s50_price()
    mksum = mksum[mksum['date'].astype(str).isin(dates)]
    flow_s50 = flow_full
    # ba_s50_data = ba_s50_data[ba_s50_data['date'].astype(str).isin(dates)]
    # swap_s50_data = swap_s50_data[swap_s50_data['date'].astype(str).isin(dates)]
    price = price.reset_index()



    # Prepare flow data
    # try:
    #     flow_s50['flow'] = flow_s50['flow'].str.replace(",","").astype(float)
    # except:
    #     pass

    flow_s50 = flow_s50.pivot_table(index='date',values='net_val', aggfunc='sum').reset_index()
    flow_s50['flow'] = flow_s50['net_val'].cumsum()

    # swap_s50_data = prep_swap(swap_s50_data)

    mid_trend = load_midtrend(price)
    
    mid_trend_res = mid_trend.reset_index()\
        .assign(date = lambda x: x['date'].dt.strftime('%Y-%m-%d') + 'T00:00:00')\
        .to_dict(orient='records')

    # -------------------- Make time all align with index data ------------------- #
    # swap_s50_data = swap_s50_data[swap_s50_data['date'].isin(dates)]
    price = price.reset_index()
    
    s50_mksum_res = [
        prep_response_index(mksum, 'foreign'),
        prep_response_index(mksum, 'individual'),
        prep_response_index(mksum, 'institution'),
        prep_response_index(mksum,'turnoverinstitution'),
        prep_response_index(mksum,'turnoverindividual'),
        prep_response_index(mksum,'turnoverforeign')
        ]
    flow_set50_res = prep_response_index(flow_s50, 'flow')
    # swap_s50_res =  prep_response_index(swap_s50_data, 'all_sig')

    try:
        s50_now_res = s50_now()
    except Exception as e:
        s50_now_res = None

    if s50_now_res :
        current_price, current_flow = s50_now_res
        today = datetime.now().date()
        formatted_today = today.strftime('%Y-%m-%d')

        new_row = pd.DataFrame({'date': [formatted_today], 'close': [current_price]})

        price = pd.concat([price, new_row], axis=0)
        price['date'] = pd.to_datetime(price['date'])
        price.drop_duplicates(subset='date', keep='last', inplace=True)
        price.sort_values('date', inplace=True)
        
    s50_last_res = prep_response_index(price, 'close')

    s50_ind = {
        'mksum_s50': s50_mksum_res,
        'flow_s50': flow_set50_res,
        'swap_s50': [],
        'mid_trend': mid_trend_res,
        'tm_s50': [[],[],[], []],
        'ba_s50': [[],[],[], []],
        'transac_s50': [[],[],[], []],
    } 
    
    return {'s50_ind': s50_ind, 's50_last': s50_last_res}



if __name__ == "__main__":
    res = main('SET50')
    print(res)



# from setup_root import *
from pathlib import Path
import sys
import os

file_dir = Path(__file__).resolve().parent
sys.path.append(str(file_dir))

workspace_dir = file_dir.parent.parent
sys.path.append(str(workspace_dir))

project_dir = file_dir.parent
sys.path.append(str(project_dir))
from utils import query 
import pandas as pd
from datetime import datetime, timedelta
import logging
# from get_logger import get_logger
from prefect import flow, task
logger = logging.getLogger(__name__)

SUMMARY_DEST_DIR = os.path.join(file_dir.parent, 'data', 'report')
os.makedirs(SUMMARY_DEST_DIR, exist_ok=True)

dest_shortsell_path = os.path.join(SUMMARY_DEST_DIR, "shortsell.csv")
dest_246_2_path = os.path.join(SUMMARY_DEST_DIR, "246_2.csv")
dest_59_2_path = os.path.join(SUMMARY_DEST_DIR, "59_2.csv")
dest_outstanding_path = os.path.join(SUMMARY_DEST_DIR, "outstanding_short.csv")

today = datetime.now().strftime("%Y-%m-%d")
yesterday = (datetime.now() - timedelta(1)).strftime("%Y-%m-%d")


@task
def update_short(validate_date: bool = False) -> dict:
    validate_dt = yesterday if validate_date else None
    today_is_monday = datetime.now().weekday() == 0    
    
    shortsell = query("SELECT * FROM sm_short_sell;")
    shortsell = shortsell.rename(columns={'VolomeVSAutoMatch': '%short'})
    shortsell.columns = shortsell.columns.str.lower()
    
    shortsell['%short'] = shortsell['%short'].replace({'%':''}, regex=True)
    shortsell['%short'] = pd.to_numeric(shortsell['%short'], errors='coerce')
    shortsell.dropna(subset=['%short'], inplace=True)
    shortsell['date'] = pd.to_datetime(shortsell['date'])
    
    dates = shortsell['date'].dt.strftime("%Y-%m-%d").unique()
    
    shortsell[['date','symbol','%short']].to_csv(dest_shortsell_path, index=False)

    if validate_date and not validate_dt in dates and not today_is_monday:
        raise Exception(f"'sm_short_sell' data not found for {validate_dt}")

@task    
def update_out_short(validate_date:bool = False):
    """
    Load outstanding short positions data.
    
    Returns:
    pd.DataFrame: The outstanding short positions data.
    """
    validate_dt = yesterday if validate_date else None
    today_is_monday = datetime.now().weekday() == 0

    df = query("SELECT * FROM outstanding_short_positions")
    df.columns = df.columns.str.lower()
    df['date'] = pd.to_datetime(df['date'], format='%Y-%m-%d', errors='coerce').dt.date
    df = df.apply(lambda x: x.astype(str).str.replace(",","").str.replace('%','') if isinstance(x,object) else x, axis=0)        
    df.to_csv(dest_outstanding_path, index=False)
    
    if validate_date and not today_is_monday:
        dates = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d').unique()
        if not validate_dt in dates:
            raise Exception(f"'outstanding_short_positions' data not found for {validate_dt}")
    else:
        return df
@task
def update_summary():
    load_246_2()
    load_59_2()

@task
def load_246_2():
    qry = """
    SELECT 
        *
    FROM
        246_2
    """
    try:
        all_246 = query(qry)
        all_246 = all_246[['symbol', 'date', 'Name_acquirer/seller', 'before_got/For_sale' , 'behind_got/For_sale']]        
        all_246['date'] = pd.to_datetime(all_246['date'], errors='coerce')

        all_246.columns = ['symbol', 'date', 'name', 'before', 'after']
        all_246['before'] = pd.to_numeric(all_246['before'], errors='coerce')
        all_246['after'] = pd.to_numeric(all_246['after'], errors='coerce')

        all_246.dropna(inplace=True)
        
        all_246.to_csv(dest_246_2_path, index=False)
        return all_246
    except Exception as e:
        raise Exception(f"[load_246_2] : {str(e)}")

@task
def load_59_2():
    try:
        small = query("select * FROM 59_2small;")
        block = query("select * FROM 59_2block;")
        all_59_query = pd.concat([small,block])
        all_59_query.columns = all_59_query.columns.str.lower()

        all_59_query.rename(columns={'date_report':'date'},inplace=True)
        all_59_query['date'] = pd.to_datetime(all_59_query['date'], errors='coerce')
        all_59_query = all_59_query[['date', 'stock', 'name', 'price', 'unit', 'type', 'value']]

        unit_is_zero_ind = all_59_query[all_59_query['value'] == 0].index
        all_59_query.drop(unit_is_zero_ind, inplace=True)
        num_cols = ['price', 'unit', 'value']
        for col in num_cols:
            all_59_query[col] = pd.to_numeric(all_59_query[col], errors='coerce')
        all_59_query.dropna(inplace=True)
        all_59_query.reset_index(drop=True, inplace=True)

        all_59_query.to_csv(dest_59_2_path, index=False)
        
        return all_59_query
    except Exception as e:
        raise Exception(f"[load_59_2] : {str(e)}")

@flow
def report_daily_update_flow(validate_date: bool = True):
    update_short(validate_date=validate_date)
    update_out_short(validate_date=validate_date)
    update_summary()


if __name__ == "__main__":
    report_daily_update_flow(True)
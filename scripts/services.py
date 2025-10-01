

import pandas as pd
import sys
import os
from pathlib import Path
import logging
file_dir = Path(__file__).parent
deploy_dir = file_dir / ".." / ".."

sys.path.append(str(deploy_dir))

from utils import query


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_set100_symbols()->list:
    stock_list_dir = project_dir / "data" / 'symbols' / "symbols"
    s100_stock_list_dir = stock_list_dir /   "set100"
    s100_stock_list_lst_path = max( s100_stock_list_dir.glob("*.csv"))
    s100_stock_list_lst_df = pd.read_csv(s100_stock_list_lst_path)
    s100_stock_list = s100_stock_list_lst_df['symbol'].values.tolist()
    return s100_stock_list

def get_set50_symbols()->list:
    stock_list_dir = project_dir / "data" / 'symbols' / "symbols"
    s50_stock_list_dir = stock_list_dir /   "set50"
    s50_stock_list_lst_path = max( s50_stock_list_dir.glob("*.csv"))
    s50_stock_list_lst_df = pd.read_csv(s50_stock_list_lst_path)
    s50_stock_list = s50_stock_list_lst_df['symbol'].values.tolist()
    return s50_stock_list

def query_outstanding_symbols(stock_list:list)->pd.DataFrame:
    qry = f"""
        SELECT 
        date, Symbol symbol, `Local+NDVR` 
        FROM outstanding_short_positions
        WHERE Symbol IN ({",".join([f"'{s}'" for s in stock_list])})
        ;
        """
    return query(qry)

def parsing_outstanding_df(out_df: pd.DataFrame) -> pd.DataFrame:
    error_date = "2025-03-28"
    error_date_dt = pd.to_datetime(error_date)
    
    out_df = out_df.rename(columns={"Local+NDVR": "outshort"})
    out_df['outshort'] = out_df['outshort'].str.replace("%", "")
    out_df['outshort'] = pd.to_numeric(out_df['outshort'], errors='coerce')
    out_df['date'] = pd.to_datetime(out_df['date'], errors='coerce')
    out_df.dropna(subset=['outshort', 'date'], inplace=True)
    out_df.loc[out_df['date'] == error_date_dt, 'outshort'] = None
    out_df['outshort'] = out_df.groupby('symbol')['outshort'].ffill()
    # out_df.reset_index( inplace=True)
    out_df['date'] = out_df['date'].dt.strftime("%Y-%m-%d")

    out_df.columns = [c.lower() for c in out_df.columns]
    return out_df    




def get_set50_outstanding():
    try:
        s50_stock_list = get_set50_symbols()
        
    except Exception as e:
        logger.error(f"Error in get_set50_symbols: {str(e)}")
        raise Exception(f"Error in get_set50_symbols: {str(e)}")
    try:
        out_df = query_outstanding_symbols(s50_stock_list)

        if out_df.empty:
            logger.warning(f"Warning in query_outstanding_symbols: No data found")
            raise Exception(f"Error in query_outstanding_symbols: No data found")

    except Exception as e:
        logger.error(f"Error in query_outstanding_symbols: {str(e)}")
        raise Exception(f"Error in query_outstanding_symbols: {str(e)}")

    try:
        parsed_out_df =  parsing_outstanding_df(out_df)
    except Exception as e:
        logger.error(f"Error in parsing_outstanding_df: {str(e)}")
        raise Exception(f"Error in parsing_outstanding_df: {str(e)}")
    
    s50_result_dict = parsed_out_df.groupby("symbol")[['date', 'outshort']].apply(lambda x: x.to_dict('records')).to_dict()
    logger.info(f"get_set50_outstanding: 200")
    
    result = {
        "symbols" : s50_stock_list,
        "data" : s50_result_dict
    }

    return result


def get_set100_outstanding():
    try:
        s100_stock_list = get_set100_symbols()

    except Exception as e:
        logger.error(f"Error in get_set100_symbols: {str(e)}")
        raise Exception(f"Error in get_set100_symbols: {str(e)}")
    try:
        out_df = query_outstanding_symbols(s100_stock_list)

        if out_df.empty:
            logger.warning(f"Warning in query_outstanding_symbols: No data found")
            raise Exception(f"Error in query_outstanding_symbols: No data found")

    except Exception as e:
        logger.error(f"Error in query_outstanding_symbols: {str(e)}")
        raise Exception(f"Error in query_outstanding_symbols: {str(e)}")

    try:
        parsed_out_df =  parsing_outstanding_df(out_df)

    except Exception as e:
        logger.error(f"Error in parsing_outstanding_df: {str(e)}")
        raise Exception(f"Error in parsing_outstanding_df: {str(e)}")

    s100_result_dict = parsed_out_df.groupby("symbol")[['date', 'outshort']].apply(lambda x: x.to_dict('records')).to_dict()
    logger.info(f"get_set100_outstanding: 200")

    result = {
        "symbols" : s100_stock_list,
        "data" : s100_result_dict
    }

    return result

if __name__ == "__main__":
    r = get_set100_outstanding()
    print(r['data'])
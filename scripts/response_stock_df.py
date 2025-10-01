from functools import reduce
from pathlib import Path
import pandas as pd
import sys 

sys.path.append(str(Path(__file__).parent))
from response_stock import main as get_stock_response
def main(sym:str) -> dict:
    data = get_stock_response(sym)
    used_col = ['price', 'swap', 'flow_accum','short','outstanding_short', 'open']
   
    dataframes = [pd.DataFrame(data[key]).dropna().rename(columns={'value': key}) for key in used_col if len(data[key]) > 0 and key in data.keys()]
    merged_df = reduce(lambda left, right: pd.merge(left, right, on='time', how='left'), dataframes)
    merged_df.drop_duplicates(subset='time', keep='last', inplace=True)
    return merged_df


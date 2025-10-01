# from setup_root import *

from pathlib import Path
import sys
file_path = Path(__file__).parent
sys.path.append(str(file_path))
import os
from prefect import flow, task
from response_index import main as get_index_response
# from projects.chatbot.bot_line.ai_trinity.response_usd import main as get_usd_response
from response_stock import main as get_stock_response


def main(symbol: str) -> dict:
    category_kw_dict = {
        'index': ['set50', 'set100', 'set', 'mai'],
        'usd': ['usd'],
    }

    category = 'stock'
    for cat, kws in category_kw_dict.items():
        if any(kw == symbol.lower() for kw in kws):
            category = cat
            break

    if category == 'index':
        res = get_index_response(symbol.upper())
        return {'index_data' : res}
    # elif category == 'usd':
    #     res = get_usd_response()
    #     return  {'usd_data' : res}
    else:
        res = get_stock_response(symbol.upper())
        return  res
    
    
if __name__ == "__main__":
    print(main("SET50"))
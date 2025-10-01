# from setup_root import *
# from projects.ideatrade.get_response import main as get_response
# from projects.ideatrade.chart_index import main as get_index_chart
# from projects.ideatrade.chart_stock import main as get_stock_chart
# from projects.ideatrade.chart_usd import main as get_usd_chart

from pathlib import Path
import sys
file_dir = Path(__file__).resolve().parent
sys.path.append(str(file_dir))

from get_response import main as get_response
from chart_index import main as get_index_chart
from chart_stock import main as get_stock_chart
from chart_usd import main as get_usd_chart


import matplotlib.pyplot as plt
import warnings

# Suppress UserWarning from matplotlib
warnings.filterwarnings("ignore", category=UserWarning, module='matplotlib')

symbol_map = {
    "COM7" : "_COM7"
}
def main(symbol:str, period_month:int = 6) -> plt.Figure:
    try:
        symbol = symbol.upper().strip()
        if symbol in symbol_map:
            symbol = symbol_map[symbol]
        response = get_response(symbol)
        if 'index_data' in response:
            return get_index_chart(symbol, response['index_data'], period_month)
        elif 'usd_data' in response:
            return get_usd_chart(period_month)
        else:
            return get_stock_chart(symbol, response, period_month)
    except Exception as e:
        return str(e)
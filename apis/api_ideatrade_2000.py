from flask import Flask, jsonify, request
from prefect import task , flow
from dotenv import load_dotenv
from pathlib import Path
import sys 
import os

file_dir = Path(__file__).resolve().parent
ideatrade_dir = file_dir / ".."
scripts_dir = ideatrade_dir / "scripts"

sys.path.append(str(ideatrade_dir))
sys.path.append(str(scripts_dir))



from flask_cors import CORS
app = Flask(__name__)
CORS(app)
import logging
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)
from datetime import datetime


from scripts.response_index import main as  get_index_response
# from scripts.response_usd import main as  get_usd_response
from scripts.response_stock import  main as get_stock_response
# from scripts.response_stock import get_stock_test_response
        
def response(symbol: str) -> dict:
    # today = datetime.now().strftime('%Y.%m.%d')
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
        # res = get_usd_response()
        # return  {'usd_data' : res}
    else:
        res = get_stock_response(symbol.upper())
        return  res

@app.route('/response/<symbol>', methods=['GET'])
def get_response(symbol):

    try:
        r_json = response(symbol)
        return jsonify(r_json)

    except Exception as e:
        logger.error(f"Error processing request for symbol {symbol}: {e}")
        return jsonify({'error': str(e)})
    

    
if __name__ == '__main__':
    app.run(host='0.0.0.0', debug=False, port=2000)
import pandas as pd
from dotenv import load_dotenv
import os

# Load environment variables with fallback chain
# 1. First load global .env
load_dotenv()



# Use prefixed environment variables for better organization
host = os.getenv('IDEATRADE_HOST', 'localhost')
port = os.getenv('IDEATRADE_PORT', '3306')
user = os.getenv('IDEATRADE_USER')
password = os.getenv('IDEATRADE_PASSWORD')
database = os.getenv('IDEATRADE_DATABASE')

symbol_rename = {
    'COM7':'COM7_'
}
from sqlalchemy import create_engine
import pandas as pd
import re
def query(qry):
    """Executes a SQL query and returns a pandas DataFrame."""
    try:
        engine = create_engine(f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}")
        df = pd.read_sql(qry, engine)
        return df
    except Exception as e:
        print(f"Error: {e}")
        return pd.DataFrame()


def get_stocks():
    df = query("select SymbolName from sm_stocks;")
    df = df['SymbolName'].tolist()
    return df

def is_used_symbol(sym:str) -> bool:
    """ 
    Filter out
    - Crypto
    - Continuous
    - Bonds
    """
    def is_crypto(sym:str) -> bool:
        return sym[-3:] == 'THB'
    def is_cont(sym:str) -> bool:
        return '_CON' in sym
    def is_bond(sym:str) -> bool:
        return bool(re.match(r'.*\d\d[CP]\d\d.*', sym))
    
    return not (is_crypto(sym) or is_cont(sym) or is_bond(sym))

def get_symbols() -> list:
    """
    Get the list of symbols from the database and filter out unwanted symbols.
    Returns:
        list: List of symbols that are not crypto, continuous, or bonds.
    """
    all_symbols = get_stocks()
    filtered_symbols = [symbol for symbol in all_symbols if is_used_symbol(symbol)]
    return filtered_symbols

if __name__ == "__main__":
    print(host + port + user + database)
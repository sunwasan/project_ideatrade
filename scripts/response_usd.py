import pandas as pd 
import numpy as np 
import os
import sys 
from dotenv import load_dotenv
load_dotenv()
from pathlib import Path
file_dir  = Path(__file__).parent
deploy_dir = file_dir / ".." / ".."

sys.path.append(str(deploy_dir))
from utils import *   


def get_usd_response():
    """
    Retrieves the USD chart data from a CSV file and returns it as a list of dictionaries.

    Returns:
        list: A list of dictionaries representing the USD chart data.
    """
    usd = pd.read_csv(f"{IDEATRADE1_DEST_DIR}/usd/usd.csv")
    usd['date'] = pd.to_datetime(usd['date'], format='%Y-%m-%d')

    return usd.to_dict(orient='records')

import yfinance as yf
import pandas as pd

def fetch_api_data(ticker: str, start_date, end_date):
    
    data = yf.download(ticker, start=start_date, end=end_date)
    data.columns = data.columns.get_level_values(0)
    
    return data
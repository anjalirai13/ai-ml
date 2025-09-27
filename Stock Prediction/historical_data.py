import time
import requests
from confluent_kafka import Producer
import json
import uuid
import os
import pandas as pd

try:
    for proxy in ["HTTP_PROXY", "HTTPS_PROXY"]:
        del os.environ[proxy]
except:
    pass

# Alpha Vantage API settings
API_KEY = ""  # Your API key for fetching stock data
STOCK_SYMBOLS = ["RELIANCE.BSE", "TATAMOTORS.BSE", "INTC"]  # List of stock symbols to track

def fetch_stock_price(symbol):
    """
    Fetch real-time stock price for the given symbol from Alpha Vantage API.

    Args:
        symbol (str): The stock ticker symbol (e.g., "AAPL" for Apple).

    Returns:
        str: The latest stock price as a string if successful, otherwise None.
    """
    # url = f"https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol={symbol}&apikey={API_KEY}"
    url = f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol={symbol}&outputsize=full&apikey={API_KEY}"
    
    response = requests.get(url)  # Send HTTP request to API
    
    try:
        data = response.json()  # Convert response to JSON format

        # Check if the response contains valid stock data
        # if "Global Quote" in data and "05. price" in data["Global Quote"]:
        #     return data["Global Quote"]["05. price"]
        if 'Time Series (Daily)' in data.keys():
            return data['Time Series (Daily)']

        # Handle API rate limit exceeded case
        elif "Note" in data:
            print("🚨 API limit exceeded! Waiting for 60 seconds before retrying...")
            time.sleep(60)  # Wait 60 seconds before retrying
            return None

        # Handle unexpected API response
        else:
            print(f"⚠️ Unexpected API response for {symbol}: {data}")

    except Exception as e:
        print(f"❌ Error fetching stock data for {symbol}: {e}")  # Print error message if API call fails

    return None  # Return None if an error occurs

def delivery_report(err, msg):
    """
    Callback function to report success or failure of message delivery.

    Args:
        err: Error message if message delivery fails.
        msg: The message that was sent to Kafka.
    """
    if err is not None:
        print(f"❌ Message delivery failed: {err}")  # Print error if message fails
    else:
        print(f"✅ Sent stock price: {msg.value().decode()}")  # Print confirmation if message is sent successfully

def process_data(data):
    df = pd.DataFrame.from_dict(data, orient='index').reset_index()
    df.columns = ['date', 'open', 'high', 'low', 'close', 'volume']
    df['open'] = df['open'].astype(float)
    df['high'] = df['high'].astype(float)
    df['low'] = df['low'].astype(float)
    df['close'] = df['close'].astype(float)
    df['volume'] = df['volume'].astype(int)
    return df

if __name__ == "__main__":
    # Fetch and send stock prices for each symbol in the list
    for symbol in STOCK_SYMBOLS:
        data = fetch_stock_price(symbol)  # Get stock price from API

        if data:
            dataset = process_data(data)
            dataset.to_csv(f"{symbol}_data.csv", sep=",", index=False)
            print(f"✅Fetched stock price for {symbol}")            
        else:
            print(f"⚠️ Failed to fetch stock price for {symbol}")  # Log failure for specific stock

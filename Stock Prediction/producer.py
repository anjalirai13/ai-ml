import time  # Used for adding delay between API calls
import requests  # Used to fetch stock prices from Alpha Vantage API
from confluent_kafka import Producer  # Kafka Producer for sending messages
import json
import uuid
import os
from datetime import datetime

try:
    for proxy in ["HTTP_PROXY", "HTTPS_PROXY"]:
        del os.environ[proxy]
except:
    pass

# Kafka credentials (Replace these with your own credentials)
brokers = ""
username = ""
password = ""
topic = "input-data"  # Kafka topic where stock prices will be sent

# Alpha Vantage API settings
API_KEY = ""  # Your API key for fetching stock data
# STOCK_SYMBOLS = ["RELIANCE.BSE", "TSLA", "GOOG"]  # List of stock symbols to track
STOCK_SYMBOLS = ["RELIANCE.BSE"]
CUTOFF_YEAR = 2024

# Configure Kafka Producer with security settings
conf = {
    'bootstrap.servers': brokers,  # Kafka broker addresses
    'security.protocol': 'SASL_SSL',  # Secure connection protocol
    'sasl.mechanisms': 'PLAIN',  # Authentication mechanism
    'sasl.username': username,  # Kafka username
    'sasl.password': password   # Kafka password
}

# Create a Kafka producer instance
producer = Producer(**conf)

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
        print(f"❌ Message delivery failed: {err}")
    else:
        print(f"✅ Sent stock price: {msg.value().decode()}")

def format_message(symbol, date, values):
    message_data = {}
    message_data["id"] = str(uuid.uuid4())
    features = {}
    features["symbol"] = symbol
    features["date"] = date
    for key, value in values.items():
        features[key.split(" ")[1]] = value
    message_data["features"] = features
    message_data["timestamp"] = str(datetime.now())
    return message_data

if __name__ == "__main__":
    try:

        # Fetch and send stock prices for each symbol in the list
        for symbol in STOCK_SYMBOLS:
            data = fetch_stock_price(symbol)  # Get stock price from API

            if data:
                
                filtered_data = {date: values for date, values in data.items() if datetime.strptime(date, '%Y-%m-%d').year >= CUTOFF_YEAR}
                sorted_data = dict(sorted(filtered_data.items(), key=lambda x: datetime.strptime(x[0], '%Y-%m-%d')))

                for date, values in sorted_data.items():
                    message_data = format_message(symbol, date, values)

                    # Send the message to Kafka
                    producer.produce(topic, key=message_data["id"], value=json.dumps(message_data), callback=delivery_report)

                    # Ensure message is sent immediately
                    producer.flush()

            else:
                print(f"⚠️ Failed to fetch stock price for {symbol}")  # Log failure for specific stock

            # Wait 60 seconds before fetching stock prices again to avoid API rate limits
        print("\n🔄 Waiting 60 seconds before next update...\n")
        time.sleep(60)

    except KeyboardInterrupt:
        print("🔴 Stopping producer...")  # Gracefully stop the producer if user interrupts (Ctrl + C)
        producer.flush()
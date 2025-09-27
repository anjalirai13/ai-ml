import sys
import os
from confluent_kafka import Consumer, KafkaException, KafkaError, TopicPartition, Producer
import json
import tensorflow as tf
import tensorflow_io as tfio
import numpy as np
from collections import deque
from sklearn.preprocessing import MinMaxScaler
from sklearn.model_selection import train_test_split
import pandas as pd
from datetime import datetime
import warnings
import time
from sklearn.metrics import mean_squared_error
warnings.filterwarnings('ignore')

# Model configuration
BATCH_SIZE = 100
N_STEPS = 50
NUM_EPOCHS = 10
BATCH_TIMEOUT = 5
MAX_POLL_ATTEMPTS = 100

# Kafka credentials
brokers = ""
username = ""
password = ""
topic = "input-data"
prediction_topic = "predictions"

# Consumer configuration
conf = {
    'bootstrap.servers': brokers,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': username,
    'sasl.password': password,
    "group.id": "temp-2",
    'enable.auto.commit': False,
    "auto.offset.reset": "earliest"
}


def create_model():
    model = tf.keras.Sequential([
        tf.keras.layers.LSTM(units=50,return_sequences=True, input_shape=(N_STEPS, 1)),
        tf.keras.layers.LSTM(units=50),
        tf.keras.layers.Dense(1)
    ])
    model.compile(optimizer="adam", loss="mse")
    
    # print(model.summary())
    return model

def preprocess_data(data, scaler, label_data=False):
    if len(data) < N_STEPS:
        raise ValueError("Data length must be greater than N_STEPS")
    
    scaled_data = scaler.transform(data)
    x_data = []
    if label_data: y_data = []
    for i in range(N_STEPS, len(data)):
        x_data.append(scaled_data[i-N_STEPS:i, 0])
        if label_data: y_data.append(scaled_data[i, 0])

    x_data = np.array(x_data)
    x_data = np.reshape(x_data, (x_data.shape[0], x_data.shape[1], 1))
    if label_data:
        y_data = np.array(y_data)
        return x_data, y_data
    else:
        return x_data

# Prepare the dataset
def prepare_data(scaler):
    df = pd.read_csv('INTC_data.csv')

    df["date"] = pd.to_datetime(df.date, format="%Y-%m-%d")
    df.index = df['date']

    data = df.sort_index(ascending=True, axis=0)
    new_dataset = pd.DataFrame(index=range(0, len(df)), columns=['date','close'])

    for i in range(0, len(data)):
        new_dataset["date"][i]=data['date'][i]
        new_dataset["close"][i]=data["close"][i]

    new_dataset.index = new_dataset.date
    new_dataset.drop("date", axis=1, inplace=True)

    dataset = new_dataset.values
    train_data, test_data = train_test_split(dataset, test_size=0.2, shuffle=False)
    scaler.fit(train_data)
    
    # Preprocess the training data
    x_train_data, y_train_data = preprocess_data(train_data, scaler, label_data=True)
    
    # Preprocess the test data
    x_test_data, y_test_data = preprocess_data(test_data, scaler, label_data=True)

    return x_train_data, y_train_data, x_test_data, y_test_data

def train_model(model, scaler):
    
    X_train, Y_train, X_test, Y_test = prepare_data(scaler)

    # Train the model
    model.fit(X_train, Y_train, epochs=50, batch_size=1, verbose=1)
    model.save('stock_prediction_lstm.h5')

    # Evaluate the model
    predictions = model.predict(X_test)
    predictions=scaler.inverse_transform(predictions)
    Y_test = scaler.inverse_transform(Y_test.reshape(-1, 1))

    # Calculate the mean squared error
    mse = mean_squared_error(Y_test, predictions)
    print("Mean Squared Error on test data: ", mse)
    print(predictions)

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

# Function to decode Kafka messages
def decode_kafka_item(item):
    item = tf.strings.as_string(item)
    data = tf.io.decode_csv(item, ["", "", "", 0.0, 0.0, 0.0, 0.0, 0.0])
    close_price = tf.cast(data[6], tf.float32)
    timestamp = tf.cast(data[2], tf.string)
    return (timestamp, close_price)

def publish_prediction(producer, id, message_data):
    global prediction_topic

    # Send the message to Kafka and Ensure message is sent immediately
    producer.produce(prediction_topic, key=id, value=json.dumps(message_data), callback=delivery_report)
    producer.flush()   

scaler = MinMaxScaler(feature_range=(0,1))
model = create_model()
train_model(model, scaler)

# Load the pre-trained model
model = tf.keras.models.load_model('stock_prediction_lstm.h5', custom_objects={'mse': tf.keras.losses.MeanSquaredError()})

consumer = Consumer(**conf)
consumer.subscribe([topic])
producer = Producer(**conf)

real_data = deque(maxlen=N_STEPS+1)
poll_attempts = 0
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            poll_attempts += 1
            if poll_attempts > MAX_POLL_ATTEMPTS:
                break
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                print('%% Partition %d [%d] reached end at offset %d\n' %
                        (msg.topic(), msg.partition(), msg.offset()))
                continue
            else:
                print('%% %s [%d] %s\n' % (msg.topic(), msg.partition(), msg.error()))
                continue
        poll_attempts = 0
        id = msg.key().decode("utf-8")
        value = json.loads(msg.value().decode("utf-8"))

        # Collect data till N steps and preprocess it
        real_data.append(float(value['features']['close']))
        if len(real_data) < N_STEPS+1:
            print("Collecting data...")
            continue

        # Predict the stock price
        stream_data = preprocess_data(np.array(real_data).reshape(-1, 1), scaler)
        predictions = model.predict(stream_data)
        predictions = scaler.inverse_transform(predictions)
        print("Received message: ", value, "Predicted price: ", predictions[0][0])

        # Prepare the prediction message
        message_data = value.copy()
        message_data["prediction_timestamp"] = str(datetime.now())
        message_data["predicted_value"] = predictions[0][0]

        time.sleep(1)
        # Update the prediction timestamp and publish stock price prediction
        # publish_prediction(producer, id, message_data)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()

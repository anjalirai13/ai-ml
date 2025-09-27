import sys
import os
from confluent_kafka import Consumer, KafkaException, KafkaError, TopicPartition
import json
import tensorflow as tf
import tensorflow_io as tfio
import numpy as np
from collections import deque
from sklearn.preprocessing import MinMaxScaler
import time
from sklearn.model_selection import train_test_split

try:
    for proxy in ["HTTP_PROXY", "HTTPS_PROXY"]:
        del os.environ[proxy]
except:
    pass

# Kafka credentials
brokers = ""
username = ""
password = ""
topic = "stock_data"

# Set environment variables for Kafka credentials
os.environ['CLOUDKARAFKA_BROKERS'] = brokers
os.environ['CLOUDKARAFKA_USERNAME'] = username
os.environ['CLOUDKARAFKA_PASSWORD'] = password
os.environ['CLOUDKARAFKA_TOPIC'] = topic

BATCH_SIZE = 100
SHUFFLE_BUFFER_SIZE = 100
NUM_COLUMNS = 2
N_STEPS = 2
LOOKUP_STEPS = [1, 2, 3]
NUM_EPOCHS = 10
BATCH_TIMEOUT = 5
MAX_POLL_ATTEMPTS = 500

# Consumer configuration
conf = {
    'bootstrap.servers': os.environ['CLOUDKARAFKA_BROKERS'],
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': os.environ['CLOUDKARAFKA_USERNAME'],
    'sasl.password': os.environ['CLOUDKARAFKA_PASSWORD'],
    "group.id": "temp-2",
    'enable.auto.commit': False,
    "auto.offset.reset": "earliest"
}

consumer = Consumer(**conf)
consumer.subscribe([topic])
time.sleep(5)

def kafka_generator():
    global consumer
    buffer = []
    start_time = time.time()
    poll_attempts = 0
    timeout = 180

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                poll_attempts += 1
                if poll_attempts >= MAX_POLL_ATTEMPTS and buffer:
                    print(f"Max poll attempts reached. Yielding {len(buffer)} samples.")
                    yield buffer
                    buffer = []
                    poll_attempts = 0
                if time.time() - start_time > timeout:
                    print("No data received for 3 minutes. Terminating consumer.")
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
            value = msg.value().decode("utf-8")
            buffer.append(value)
            if len(buffer) >= BATCH_SIZE:
                yield buffer
                buffer = []
                poll_attempts = 0
            start_time = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        if buffer:
            yield buffer
        consumer.close()

# Function to decode Kafka messages
def decode_kafka_item(item):
    item = tf.strings.as_string(item)
    data = tf.io.decode_csv(item, ["", "", "", 0.0, 0.0, 0.0, 0.0, 0.0])
    close_price = tf.cast(data[6], tf.float32)
    timestamp = tf.cast(data[2], tf.string)
    return (timestamp, close_price)

def create_model():
    model = tf.keras.Sequential([
        # tf.keras.layers.Input(shape=(NUM_COLUMNS,)),
        tf.keras.layers.Input(shape=(N_STEPS, 1)),
        tf.keras.layers.LSTM(128, return_sequences=True),
        tf.keras.layers.Dropout(0.2),
        tf.keras.layers.LSTM(256, return_sequences=False),
        tf.keras.layers.Dropout(0.4),
        tf.keras.layers.Dense(128, activation="relu"),
        tf.keras.layers.Dropout(0.4),
        tf.keras.layers.Dense(len(LOOKUP_STEPS), activation="linear")
    ])
    
    model.compile(optimizer="adam", loss=tf.keras.losses.MeanSquaredError(), metrics=['accuracy'])

    # print(model.summary())

    return model

dataset = tf.data.Dataset.from_generator(
    kafka_generator,
    output_signature=tf.TensorSpec(shape=(None,), dtype=tf.string)
)

# Initialize scaler and deque for sequences
scaler = MinMaxScaler()
sequences = deque(maxlen=N_STEPS)

# Function to preprocess received data
def preprocess_data(batch):
    batch = np.array(batch)
    scaled_batch = scaler.fit_transform(batch)
    sequence_data = []
    target_data = []

    for i in range(len(scaled_batch) - N_STEPS - max(LOOKUP_STEPS) + 1):
        seq = scaled_batch[i:i + N_STEPS]
        targets = [scaled_batch[i + N_STEPS + step -1, 0] for step in LOOKUP_STEPS]
        sequence_data.append(seq)
        target_data.append(targets)
    
    sequence_data = np.array(sequence_data)
    target_data = np.array(target_data)

    # Split the data into 80% training and 20% testing
    train_seq, test_seq, train_tgt, test_tgt = train_test_split(sequence_data, target_data, test_size=0.2, random_state=42)
    return train_seq, test_seq, train_tgt, test_tgt

test_set = None

model = create_model()

try:
    for epoch in range(NUM_EPOCHS):
        for mini_ds in dataset:

            decoded_mini_ds = [decode_kafka_item(item) for item in mini_ds]
            print("decode_mini_ds: ", decoded_mini_ds)

            timestamps, close_prices = zip(*decoded_mini_ds)
            timestamps = tf.convert_to_tensor(timestamps)
            close_prices = tf.convert_to_tensor(close_prices)

            train_seq, test_seq, train_tgt, test_tgt = preprocess_data(close_prices.numpy().reshape(-1, 1))
            
            train_mini_ds = tf.data.Dataset.from_tensor_slices((train_seq, train_tgt)).batch(BATCH_SIZE)
            test_mini_ds = tf.data.Dataset.from_tensor_slices((test_seq, test_tgt)).batch(BATCH_SIZE)

            print("train_mini_ds: ", list(train_mini_ds.as_numpy_iterator()))
            print("test_mini_ds: ", list(test_mini_ds.as_numpy_iterator()))

            # Keep test dataset size fixed (max 1000 samples)
            if epoch == 0:
                test_set = test_mini_ds
            else:
                test_set = test_set.concatenate(test_mini_ds)#.take(1000)

            # Train only if mini_ds has data
            if len(list(train_mini_ds)) > 0:
                model.fit(train_mini_ds, epochs=1, verbose=1)
                print("Model Fit Done")

            # Evaluate on rolling test set
            if test_set is not None and len(list(test_set)) > 0:
                print("Model Evaluation")
                # eval_loss, eval_mae, eval_rmse, eval_mape = model.evaluate(test_set, verbose=1)
                out = model.evaluate(test_set, verbose=1)
                print(f"Epoch {epoch+1}, out: {out}")
                # print(f"Epoch {epoch+1} - Loss: {eval_loss:.4f}, MAE: {eval_mae:.4f}, RMSE: {eval_rmse:.4f}, MAPE: {eval_mape:.2f}%")
            else:
                print("Test set is empty or invalid.")

except KeyboardInterrupt:
    print("\nTraining interrupted. Saving model...")
    model.save("lstm_kafka_model.h5")
    print("Model saved successfully. Exiting...")

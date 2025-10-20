"""
Streaming data consumer
"""
from datetime import datetime
from kafka import KafkaConsumer
import mysql.connector

# Connect to database
TOPIC='toll-traffic'
DATABASE = 'tolldata_db'
USERNAME = 'root'
PASSWORD = 'mysqlroot'

print(f"--- Connecting to the database: {DATABASE} ---")
try:
    connection = mysql.connector.connect(host='localhost', database=DATABASE, user=USERNAME, password=PASSWORD)
except mysql.connector.Error as e:
    print(f"Could not connect to database: {e}")
else:
    print(f"Connection to the {DATABASE} was successful")
cursor = connection.cursor()


print("\n--- Connecting to Kafka ---")
consumer = KafkaConsumer(TOPIC)
print("Connection to the Kafka was successful")
print(f"\nReading messages from the topic {TOPIC}:")
for msg in consumer:

    # Extract information from kafka
    message = msg.value.decode("utf-8")

    # Transform the date format to suit the database schema
    (timestamp, vehcile_id, vehicle_type, plaza_id) = message.split(",")

    # date str -> data object
    dateobj = datetime.strptime(timestamp, '%a %b %d %H:%M:%S %Y')
    timestamp = dateobj.strftime("%Y-%m-%d %H:%M:%S")

    # Loading data into the database table
    sql_statement = "insert into livetolldata values(%s,%s,%s,%s)"
    result = cursor.execute(sql_statement, (timestamp, vehcile_id, vehicle_type, plaza_id))
    print(f"A {vehicle_type} was inserted into the database")
    connection.commit()
connection.close()
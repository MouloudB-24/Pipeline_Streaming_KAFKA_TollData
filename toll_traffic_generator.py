"""
Top Traffic Simulator
"""
from time import sleep, time, ctime
from random import random, randint, choice
from kafka import KafkaProducer
producer = KafkaProducer(bootstrap_servers='localhost:9092')

TOPIC = 'toll-traffic'

VEHICLE_TYPES = ("car", "car", "car", "car", "car", "car", "car", "car",
                 "car", "car", "car", "truck", "truck", "truck",
                 "truck", "van", "van")

for _ in range(10000):
    # Generate toll station data 
    now = ctime(time())
    vehicle_id = randint(10000, 10000000)
    vehicle_type = choice(VEHICLE_TYPES)
    plaza_id = randint(4000, 4010)
    
    # Create and convert event in bytes
    message = f"{now},{vehicle_id},{vehicle_type},{plaza_id}"
    message = bytearray(message.encode("utf-8")) 
    
    # Show traffic
    print(f"A {vehicle_type} has passed by the toll plaza {plaza_id} at {now}")
    
    # 
    producer.send(TOPIC, message)
    sleep(random() * 2)

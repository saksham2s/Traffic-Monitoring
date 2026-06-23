import os
import uuid
import threading
import random
import time
from datetime import datetime, timedelta

from confluent_kafka import SerializingProducer
import simplejson as json

CITIES = {
    "Delhi":    {"Latitude": 28.7041, "Longitude": 77.1025},
    "Kolkata":  {"Latitude": 22.5726, "Longitude": 88.3639},
    "Mumbai":   {"Latitude": 19.0760, "Longitude": 72.8777},
    "Bengaluru":{"Latitude": 12.9716, "Longitude": 77.5946},
    "Chennai":  {"Latitude": 13.0827, "Longitude": 80.2707},
    "Jaipur":   {"Latitude": 26.9124, "Longitude": 75.7873},
}

ROUTES = [
    ("Delhi", "Kolkata"),
    ("Mumbai", "Bengaluru"),
    ("Chennai", "Jaipur"),
    ("Delhi", "Jaipur"),      
    ("Bengaluru", "Chennai"),
]

# Number of concurrent vehicles to simulate (1 per route defined above).
NUM_VEHICLES = 5

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
VEHICLE_TOPIC  = os.getenv('VEHICLE_TOPIC', 'vehicle_data')
GPS_TOPIC      = os.getenv('GPS_TOPIC', 'gps_data')
TRAFFIC_TOPIC  = os.getenv('TRAFFIC_TOPIC', 'traffic_data')
WEATHER_TOPIC  = os.getenv('WEATHER_TOPIC', 'weather_data')
EMG_TOPIC      = os.getenv('EMG_TOPIC', 'emg_data')


class VehicleState:
    def __init__(self, device_id, origin_city, destination_city):
        self.device_id = device_id
        self.origin_name = origin_city
        self.destination_name = destination_city

        origin = CITIES[origin_city]
        destination = CITIES[destination_city]

        self.location = origin.copy()
        self.destination = destination
        self.lat_increment = (destination['Latitude'] - origin['Latitude']) / 100
        self.lon_increment = (destination['Longitude'] - origin['Longitude']) / 100

        self.current_time = datetime.now()

    def advance_time(self):
        self.current_time += timedelta(seconds=random.randint(30, 60))
        return self.current_time

    def move(self):
        self.location['Latitude'] += self.lat_increment + random.uniform(-0.0008, 0.0008)
        self.location['Longitude'] += self.lon_increment + random.uniform(-0.0008, 0.0008)
        return self.location

    def has_arrived(self):
        lat_diff = abs(self.location['Latitude'] - self.destination['Latitude'])
        lon_diff = abs(self.location['Longitude'] - self.destination['Longitude'])
        return lat_diff < 0.05 and lon_diff < 0.05

def generate_vehicle_data(vehicle: VehicleState):
    location = vehicle.move()
    return {
        'id': str(uuid.uuid4()),
        'deviceId': vehicle.device_id,
        'timestamp': vehicle.advance_time().isoformat(),
        'location': {
            'Latitude': location['Latitude'],
            'Longitude': location['Longitude'],
        },
        'speed': random.uniform(10, 80),
        'direction': 'North-East',
        'Brand': random.choice(['AUDI', 'TOYOTA', 'HYUNDAI', 'TATA']),
        'model': random.choice(['Q7', 'INNOVA', 'CRETA', 'NEXON']),
        'year': '2024',
    }


def generate_gps_data(device_id, timestamp, vehicle_type='private'):
    return {
        'id': str(uuid.uuid4()),
        'deviceId': device_id,
        'timestamp': timestamp,
        'speed': random.uniform(0, 80),
        'direction': 'North-East',
        'vehicleType': vehicle_type,
    }


def generate_camera_data(device_id, location, timestamp, camera_id):
    return {
        'id': str(uuid.uuid4()),
        'deviceId': device_id,
        'cameraId': camera_id,
        'timestamp': timestamp,
        'location': location,
        'snapshot': 'Base64EncodedString',
    }


def generate_weather_data(device_id, timestamp, location):
    return {
        'id': str(uuid.uuid4()),
        'deviceId': device_id,
        'timestamp': timestamp,
        'location': location,
        'temperature': random.uniform(15, 45),
        'weather_condition': random.choice(['sunny', 'cloudy', 'rainy', 'foggy']),
        'precipitation': random.uniform(0, 25),
        'windSpeed': random.uniform(0, 50),
        'AQI': random.uniform(0, 300),
    }


def generate_emergency_data(device_id, location, timestamp):
    if random.random() > 0.05:  
        return None

    return {
        'id': str(uuid.uuid4()),
        'deviceId': device_id,
        'timestamp': timestamp,
        'location': location,
        'incident_id': str(uuid.uuid4()),
        'type': random.choice(['accident', 'fire', 'medical', 'police']),
        'status': random.choice(['active', 'resolved']),
        'description': 'Auto-generated incident for simulation purposes',
    }


def json_serializer(obj):
    if isinstance(obj, uuid.UUID):
        return str(obj)
    raise TypeError(f'Unable to serialize object of type {type(obj)}')


def delivery_report(err, msg):
    if err is not None:
        print(f'[ERROR] Message delivery failed: {err}')


def produce_data_to_kafka(producer, topic, data):
    if data is None:
        return  
    producer.produce(
        topic,
        key=str(data['id']),
        value=json.dumps(data, default=json_serializer).encode('utf-8'),
        on_delivery=delivery_report,
    )
    producer.poll(0)

def simulate_journey(producer, vehicle: VehicleState):
    print(f"[{vehicle.device_id}] Starting journey: {vehicle.origin_name} -> {vehicle.destination_name}")

    while True:
        vehicle_data = generate_vehicle_data(vehicle)
        gps_data = generate_gps_data(vehicle.device_id, vehicle_data['timestamp'])
        traffic_data = generate_camera_data(
            vehicle.device_id, vehicle_data['location'], vehicle_data['timestamp'],
            camera_id=f'cam-{vehicle.device_id}'
        )
        weather_data = generate_weather_data(
            vehicle.device_id, vehicle_data['timestamp'], vehicle_data['location']
        )
        emergency_data = generate_emergency_data(
            vehicle.device_id, vehicle_data['location'], vehicle_data['timestamp']
        )

        if vehicle.has_arrived():
            print(f"[{vehicle.device_id}] Reached {vehicle.destination_name}. Ending simulation for this vehicle.")
            break

        produce_data_to_kafka(producer, VEHICLE_TOPIC, vehicle_data)
        produce_data_to_kafka(producer, GPS_TOPIC, gps_data)
        produce_data_to_kafka(producer, TRAFFIC_TOPIC, traffic_data)
        produce_data_to_kafka(producer, WEATHER_TOPIC, weather_data)
        produce_data_to_kafka(producer, EMG_TOPIC, emergency_data)

        time.sleep(5)

    producer.flush()


def run_vehicle_thread(origin, destination, vehicle_index):
    """Each thread gets its own Kafka producer + vehicle state."""
    producer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'error_cb': lambda err: print(f'[KAFKA ERROR] {err}'),
    }
    producer = SerializingProducer(producer_config)
    device_id = f"VEH-{vehicle_index}-{origin[:3].upper()}{destination[:3].upper()}"
    vehicle = VehicleState(device_id, origin, destination)

    try:
        simulate_journey(producer, vehicle)
    except Exception as e:
        print(f"[{device_id}] Unexpected error: {e}")


if __name__ == "__main__":
    random.seed() 

    threads = []
    for i, (origin, destination) in enumerate(ROUTES[:NUM_VEHICLES]):
        t = threading.Thread(target=run_vehicle_thread, args=(origin, destination, i), daemon=True)
        threads.append(t)
        t.start()
        time.sleep(1)

    try:
        for t in threads:
            t.join()
        print("All vehicles have completed their journeys.")
    except KeyboardInterrupt:
        print("\nSimulation stopped by user.")

from kafka import KafkaProducer
import json



class KafkaManager:
    def __init__(self, bootstrap_servers):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print(f"Alarm Data Producer connected to {bootstrap_servers}")

    def send_meter_message(self, topic, name, meter_target, meter_value):
        """Send a structured alarm message to Kafka."""

        message = {
            "name": name,
            "meter_target": meter_target,
            "meter_value": meter_value,
        }
        self.producer.send(topic, message)
        

    def close(self):
        """Flush and close the producer."""
        self.producer.flush()
        self.producer.close()

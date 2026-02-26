from flask import Flask
from src.config import Config
from src.database import Database
from src.kafka import KafkaConsumer
from src.routes import analytics_bp
import os

app = Flask(__name__)
app.config.from_object(Config)

# Register blueprints
app.register_blueprint(analytics_bp)

# Initialize database
db = Database()
db.connect()

# Initialize Kafka consumer
kafka_consumer = None

def start_kafka_consumer():
    global kafka_consumer
    kafka_consumer = KafkaConsumer()
    kafka_consumer.start()

@app.route('/health')
def health():
    return {'status': 'healthy', 'service': 'analytics-service'}

if __name__ == '__main__':
    # Start Kafka consumer in background
    import threading
    kafka_thread = threading.Thread(target=start_kafka_consumer, daemon=True)
    kafka_thread.start()

    app.run(host='0.0.0.0', port=Config.PORT, debug=Config.DEBUG)

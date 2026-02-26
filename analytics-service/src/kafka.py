import json
import logging
from kafka import KafkaConsumer
from src.config import Config
from src.database import Database

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class KafkaConsumerService:
    def __init__(self):
        self.consumer = None
        self.db = Database()
        self.db.connect()

    def start(self):
        try:
            self.consumer = KafkaConsumer(
                'order.events',
                'payment.events',
                'product.events',
                bootstrap_servers=Config.KAFKA_BROKERS,
                group_id='analytics-service',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',
                enable_auto_commit=True
            )

            logger.info("Kafka consumer started")

            for message in self.consumer:
                try:
                    self.process_event(message.topic, message.value)
                except Exception as e:
                    logger.error(f"Error processing event: {e}")

        except Exception as e:
            logger.error(f"Failed to start Kafka consumer: {e}")

    def process_event(self, topic, data):
        event_type = data.get('event_type', '')
        logger.info(f"Processing {event_type} event from {topic}")

        if topic == 'order.events':
            self.handle_order_event(data)
        elif topic == 'payment.events':
            self.handle_payment_event(data)
        elif topic == 'product.events':
            self.handle_product_event(data)

    def handle_order_event(self, data):
        event_type = data.get('event_type', '')
        order_data = data.get('data', {})

        self.db.query("""
            INSERT INTO analytics_events (event_type, user_id, order_id, amount)
            VALUES (%s, %s, %s, %s)
        """, (event_type, order_data.get('user_id'), order_data.get('id'), order_data.get('total_amount')))

        # Update daily summary
        self.update_sales_summary(order_data)

    def handle_payment_event(self, data):
        event_type = data.get('event_type', '')
        payment_data = data.get('data', {})

        self.db.query("""
            INSERT INTO analytics_events (event_type, user_id, order_id, amount)
            VALUES (%s, %s, %s, %s)
        """, (event_type, payment_data.get('user_id'), payment_data.get('order_id'), payment_data.get('amount')))

    def handle_product_event(self, data):
        event_type = data.get('event_type', '')
        product_data = data.get('data', {})

        self.db.query("""
            INSERT INTO analytics_events (event_type, product_id)
            VALUES (%s, %s)
        """, (event_type, product_data.get('id')))

    def update_sales_summary(self, order_data):
        from datetime import datetime

        date = datetime.now().date()
        amount = order_data.get('total_amount', 0)

        # Try to update existing record, or insert new
        self.db.query("""
            INSERT INTO sales_summary (date, total_orders, total_revenue)
            VALUES (%s, 1, %s)
            ON CONFLICT (date) DO UPDATE SET
                total_orders = sales_summary.total_orders + 1,
                total_revenue = sales_summary.total_revenue + %s
        """, (date, amount, amount))

    def stop(self):
        if self.consumer:
            self.consumer.close()


class KafkaConsumer:
    """Simple wrapper for backwards compatibility"""
    def __init__(self):
        self.consumer = KafkaConsumerService()

    def start(self):
        self.consumer.start()

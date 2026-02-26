import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    PORT = int(os.getenv('PORT', 8086))
    DEBUG = os.getenv('DEBUG', 'False').lower() == 'true'

    DB_HOST = os.getenv('DB_HOST', 'localhost')
    DB_PORT = int(os.getenv('DB_PORT', 5432))
    DB_USER = os.getenv('DB_USER', 'ecommerce')
    DB_PASSWORD = os.getenv('DB_PASSWORD', 'ecommerce123')
    DB_NAME = os.getenv('DB_NAME', 'ecommerce')

    KAFKA_BROKERS = os.getenv('KAFKA_BROKERS', 'localhost:9092').split(',')

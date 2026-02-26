import psycopg2
from psycopg2.extras import RealDictCursor
from src.config import Config

class Database:
    def __init__(self):
        self.conn = None

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=Config.DB_HOST,
                port=Config.DB_PORT,
                user=Config.DB_USER,
                password=Config.DB_PASSWORD,
                database=Config.DB_NAME
            )
            print("Connected to database")
            self.init_tables()
        except Exception as e:
            print(f"Failed to connect to database: {e}")
            self.conn = None

    def init_tables(self):
        if not self.conn:
            return

        migrations = [
            """CREATE TABLE IF NOT EXISTS analytics_events (
                id SERIAL PRIMARY KEY,
                event_type VARCHAR(100) NOT NULL,
                user_id INTEGER,
                order_id INTEGER,
                product_id INTEGER,
                amount DECIMAL(10, 2),
                metadata JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TABLE IF NOT EXISTS sales_summary (
                id SERIAL PRIMARY KEY,
                date DATE NOT NULL,
                total_orders INTEGER DEFAULT 0,
                total_revenue DECIMAL(10, 2) DEFAULT 0,
                total_customers INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(date)
            )""",
            """CREATE TABLE IF NOT EXISTS product_performance (
                id SERIAL PRIMARY KEY,
                product_id INTEGER NOT NULL,
                date DATE NOT NULL,
                views INTEGER DEFAULT 0,
                orders INTEGER DEFAULT 0,
                revenue DECIMAL(10, 2) DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(product_id, date)
            )""",
            "CREATE INDEX IF NOT EXISTS idx_analytics_events_date ON analytics_events(created_at)",
            "CREATE INDEX IF NOT EXISTS idx_analytics_events_type ON analytics_events(event_type)",
            "CREATE INDEX IF NOT EXISTS idx_sales_summary_date ON sales_summary(date)",
        ]

        with self.conn.cursor() as cursor:
            for migration in migrations:
                cursor.execute(migration)
            self.conn.commit()

    def query(self, sql, params=None):
        if not self.conn:
            return []

        with self.conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(sql, params or ())
            if sql.strip().upper().startswith('SELECT'):
                return cursor.fetchall()
            else:
                self.conn.commit()
                return []

    def close(self):
        if self.conn:
            self.conn.close()

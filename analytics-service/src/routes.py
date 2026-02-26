from flask import Blueprint, jsonify, request
from src.database import Database
from datetime import datetime, timedelta

analytics_bp = Blueprint('analytics', __name__)
db = Database()
db.connect()

@analytics_bp.route('/api/analytics/sales', methods=['GET'])
def get_sales_analytics():
    """Get sales analytics"""
    days = request.args.get('days', 30, type=int)

    result = db.query("""
        SELECT
            date,
            total_orders,
            total_revenue,
            total_customers
        FROM sales_summary
        WHERE date >= CURRENT_DATE - INTERVAL '%s days'
        ORDER BY date DESC
    """, (days,))

    # Get totals
    totals = db.query("""
        SELECT
            COALESCE(SUM(total_orders), 0) as total_orders,
            COALESCE(SUM(total_revenue), 0) as total_revenue,
            COALESCE(SUM(total_customers), 0) as total_customers
        FROM sales_summary
        WHERE date >= CURRENT_DATE - INTERVAL '%s days'
    """, (days,))

    return jsonify({
        'daily': result,
        'totals': totals[0] if totals else {'total_orders': 0, 'total_revenue': 0, 'total_customers': 0},
        'period_days': days
    })

@analytics_bp.route('/api/analytics/users', methods=['GET'])
def get_user_analytics():
    """Get user analytics"""
    days = request.args.get('days', 30, type=int)

    # Get user stats from analytics events
    result = db.query("""
        SELECT
            DATE(created_at) as date,
            COUNT(DISTINCT user_id) as active_users,
            COUNT(*) as total_events
        FROM analytics_events
        WHERE created_at >= CURRENT_DATE - INTERVAL '%s days'
            AND user_id IS NOT NULL
        GROUP BY DATE(created_at)
        ORDER BY date DESC
    """, (days,))

    # Get new users (simplified - using login events as proxy)
    new_users = db.query("""
        SELECT COUNT(DISTINCT user_id) as new_users
        FROM analytics_events
        WHERE event_type = 'user.created'
            AND created_at >= CURRENT_DATE - INTERVAL '%s days'
    """, (days,))

    return jsonify({
        'daily': result,
        'new_users': new_users[0]['new_users'] if new_users else 0,
        'period_days': days
    })

@analytics_bp.route('/api/analytics/products', methods=['GET'])
def get_product_analytics():
    """Get product analytics"""
    limit = request.args.get('limit', 10, type=int)

    # Get top products by revenue
    result = db.query("""
        SELECT
            product_id,
            COUNT(*) as order_count,
            SUM(amount) as total_revenue
        FROM analytics_events
        WHERE event_type = 'order.created'
            AND product_id IS NOT NULL
        GROUP BY product_id
        ORDER BY total_revenue DESC
        LIMIT %s
    """, (limit,))

    return jsonify({
        'top_products': result,
        'limit': limit
    })

@analytics_bp.route('/api/analytics/dashboard', methods=['GET'])
def get_dashboard():
    """Get dashboard summary"""
    # Today's stats
    today = db.query("""
        SELECT
            COALESCE(SUM(total_orders), 0) as orders,
            COALESCE(SUM(total_revenue), 0) as revenue
        FROM sales_summary
        WHERE date = CURRENT_DATE
    """)

    # This month's stats
    month = db.query("""
        SELECT
            COALESCE(SUM(total_orders), 0) as orders,
            COALESCE(SUM(total_revenue), 0) as revenue
        FROM sales_summary
        WHERE date >= DATE_TRUNC('month', CURRENT_DATE)
    """)

    # Last 7 days trend
    trend = db.query("""
        SELECT
            date,
            total_orders,
            total_revenue
        FROM sales_summary
        WHERE date >= CURRENT_DATE - INTERVAL '7 days'
        ORDER BY date
    """)

    return jsonify({
        'today': today[0] if today else {'orders': 0, 'revenue': 0},
        'month': month[0] if month else {'orders': 0, 'revenue': 0},
        'trend': trend
    })

@analytics_bp.route('/api/analytics/events', methods=['GET'])
def get_events():
    """Get raw analytics events"""
    limit = request.args.get('limit', 100, type=int)
    event_type = request.args.get('type')

    if event_type:
        result = db.query("""
            SELECT * FROM analytics_events
            WHERE event_type = %s
            ORDER BY created_at DESC
            LIMIT %s
        """, (event_type, limit))
    else:
        result = db.query("""
            SELECT * FROM analytics_events
            ORDER BY created_at DESC
            LIMIT %s
        """, (limit,))

    return jsonify(result)

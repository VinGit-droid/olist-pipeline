import os
import pandas as pd
from sqlalchemy import create_engine, text
from prefect import task
from pipeline.config import DATABASE_URL, DATA_FOLDER

engine = create_engine(DATABASE_URL)

@task
def read_and_merge_all():
    # Read all CSV data files
    orders = pd.read_csv(os.path.join(DATA_FOLDER, "olist_orders_dataset.csv"))
    items = pd.read_csv(os.path.join(DATA_FOLDER, "olist_order_items_dataset.csv"))
    payments = pd.read_csv(os.path.join(DATA_FOLDER, "olist_order_payments_dataset.csv"))
    customers = pd.read_csv(os.path.join(DATA_FOLDER, "olist_customers_dataset.csv"))

    # Merge orders with customers on customer_id (adds location info)
    df = orders.merge(customers, on="customer_id", how="left")
    
    # Merge with order items on order_id
    df = df.merge(items, on="order_id", how="left")

    # Merge with payments on order_id
    df = df.merge(payments, on="order_id", how="left")

    return df

@task
def clean_data(df):
    # Clean and convert columns, fill missing values
    for date_col in ['order_purchase_timestamp', 'order_approved_at', 'order_delivered_carrier_date',
                     'order_delivered_customer_date', 'order_estimated_delivery_date', 'shipping_limit_date']:
        df[date_col] = pd.to_datetime(df[date_col], errors='coerce')

    df['payment_value'] = df['payment_value'].fillna(0)
    df['price'] = df['price'].fillna(0)
    df['freight_value'] = df['freight_value'].fillna(0)
    
    # Calculate delivery_time_days (customer delivery date - purchase date)
    df['delivery_time_days'] = (df['order_delivered_customer_date'] - df['order_purchase_timestamp']).dt.days.fillna(-1)

    # Create delivery status based on delivery time
    df['delivery_status'] = df['delivery_time_days'].apply(lambda x: "On Time" if 0 <= x <= 7 else ("Late" if x > 7 else "Not Delivered"))

    # Fill missing state with Unknown
    df['customer_state'] = df['customer_state'].fillna("Unknown")
    with engine.connect() as connection:
        df.to_sql(
        name='merged_orders',
        con=connection,
        if_exists='replace',
        index=False,
        method='multi',           # speeds up bulk insert
        chunksize=1000            # insert in batches of 1000 rows
    )
    return df

@task
def load_to_postgres(df):
    # Load cleaned DataFrame to 'merged_orders' table in PostgreSQL
    df.to_sql('merged_orders', con=engine, if_exists='replace', index=False)

@task
def create_analytics_tables():
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS sales_summary;"))
        # Sales summary grouped by customer_city and customer_state
        conn.execute(text("""
            CREATE TABLE sales_summary AS
            SELECT customer_city, customer_state,
                   COUNT(DISTINCT order_id) AS total_orders,
                   SUM(price) AS total_sales,
                   SUM(freight_value) AS total_freight
            FROM merged_orders
            GROUP BY customer_city, customer_state;
        """))

        conn.execute(text("DROP TABLE IF EXISTS delivery_performance;"))
        # Delivery performance summary by state and delivery status
        conn.execute(text("""
            CREATE TABLE delivery_performance AS
            SELECT customer_state, delivery_status,
                   COUNT(order_id) AS total_deliveries,
                   AVG(delivery_time_days) AS avg_delivery_days
            FROM merged_orders
            GROUP BY customer_state, delivery_status;
        """))

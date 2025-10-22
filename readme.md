Data Pipeline with FastAPI, Prefect, PostgreSQL & Grafana
---------------------------------------------------------------
This project builds an end-to-end data pipeline using the open Olist E-commerce datasets.
It automates data ingestion, cleaning, transformation, PostgreSQL storage, analytics table generation, and visualizes business insights on Grafana.

🚀 Features
    • FastAPI backend serving CSV data as a RESTful JSON API.
    • Prefect pipeline orchestration, scheduled every 1 hour.
    • PostgreSQL database for storing merged and cleaned datasets.
    • Grafana dashboard integration for live business insights.
    • Modular design: separate components for API, pipeline logic, and ETL orchestration.

🧩 Datasets Used
File Name
Key Columns / Description
olist_orders_dataset.csv
Order lifecycle timestamps, status
olist_order_items_dataset.csv
Item details, price, freight
olist_order_payments_dataset.csv
Order payment type, amount
olist_customers_dataset.csv
Customer location, city, state


📁 Folder Structure
project_root/
│
├── app/
│   ├── api.py                   # FastAPI API serving CSV data as JSON endpoint
│
├── pipeline/
│   ├── config.py                # PostgreSQL connection config & data folder
│   ├── tasks.py                 # Prefect tasks: read, merge, clean, load, summarize
│   └── flow.py                  # Prefect flow orchestration (hourly run)
│
├── data/                        # CSV data files
│   ├── olist_orders_dataset.csv
│   ├── olist_order_items_dataset.csv
│   ├── olist_order_payments_dataset.csv
│   └── olist_customers_dataset.csv
│
├── run_prefect_pipeline.py       # Manual trigger script for pipeline
├── requirements.txt              # Dependencies
└── README.md                     # This documentation


🛠️ Technologies Used
    • Python 3.10+
    • FastAPI — REST API for accessing data
    • Prefect 2.x — For flow orchestration & scheduling
    • SQLAlchemy — PostgreSQL connection engine
    • PostgreSQL (local) — Analytics data store
    • Grafana — Visualization dashboard

⚙️ Setup Instructions
1. Clone the repository
git clone https://github.com/<your-username>/olist-pipeline.git
cd olist-pipeline

2. Create a virtual environment
python3 -m venv venv
source venv/bin/activate

3. Install dependencies
pip install -r requirements.txt

Example requirements.txt file:
fastapi
uvicorn
pandas
sqlalchemy
psycopg2-binary
prefect


4. Prepare PostgreSQL Database
Ensure PostgreSQL is installed and running.
sudo service postgresql start

Log into the PostgreSQL terminal:
sudo -u postgres psql

Create a new database:
CREATE DATABASE mytestdb;

Then update the connection string in pipeline/config.py:
DATABASE_URL = "postgresql://postgres:<yourpassword>@localhost:5432/mytestdb"


5. Prefect Setup
Start Prefect Orion server:
prefect orion start

Keep this terminal open.
Then open a second terminal to run your pipeline manually once:
python run_prefect_pipeline.py

This will:
    1. Read and merge all four Olist CSVs.
    2. Clean and prepare the data.
    3. Load merged data into PostgreSQL (merged_orders table).
    4. Create two analytics-ready tables:
        ◦ sales_summary (aggregates by city & state)
        ◦ delivery_performance (aggregates by delivery status)
The pipeline will automatically run every hour once registered.

6. Start FastAPI Server
Serve one dataset (Orders) as a JSON API using FastAPI:
uvicorn app.api:app --reload

Visit your browser:
http://127.0.0.1:8000/orders


7. Visualize in Grafana
    1. Install Grafana:
sudo apt-get install -y grafana
sudo systemctl start grafana-server
sudo systemctl enable grafana-server

    2. Login:
        ◦ URL: http://localhost:3000
        ◦ Default credentials: admin / admin
    3. Add PostgreSQL as data source:
        ◦ Host: localhost:5432
        ◦ Database: mytestdb
        ◦ User: postgres
        ◦ Password: <yourpassword>
    4. Create dashboard panels using these SQLs:
Chart Type
SQL Query
Description
Bar Chart
SELECT customer_state, SUM(price) AS total_sales FROM sales_summary GROUP BY customer_state;
Compare total sales by state
Pie Chart
SELECT delivery_status, SUM(total_deliveries) FROM delivery_performance GROUP BY delivery_status;
Show delivery status share
Gauge
SELECT AVG(avg_delivery_days) FROM delivery_performance;
Monitor average delivery time
Table
SELECT * FROM merged_orders ORDER BY order_purchase_timestamp DESC LIMIT 10;
Recent orders info


🧭 Execution Flow
    1. Prefect Flow
Reads CSV → Cleans → Loads PostgreSQL → Creates summarized tables → Runs hourly.
    2. FastAPI Layer
Exposes raw olist_orders_dataset.csv as JSON endpoint.
    3. Grafana Dashboards
Monitors KPIs aggregated in PostgreSQL.

✅ Deliverables
    • Automated hourly refresh of Olist datasets in PostgreSQL.
    • Analytics-ready tables (sales_summary, delivery_performance).
    • API endpoint for quick raw data access.
    • 4 Grafana Visualizations:
Bar chart, pie chart, gauge, and data table.

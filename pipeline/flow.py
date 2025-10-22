from prefect import flow
from prefect.server.schemas.schedules import IntervalSchedule
from datetime import timedelta
from pipeline.tasks import read_and_merge_all, clean_data, load_to_postgres, create_analytics_tables
from pipeline.config import DATA_FOLDER

schedule = IntervalSchedule(interval=timedelta(hours=1))

@flow(name="Olist Data Pipeline")
def pipeline_flow():
    df = read_and_merge_all()
    df_clean = clean_data(df)
    load_to_postgres(df_clean)
    create_analytics_tables()

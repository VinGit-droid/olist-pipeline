from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
import pandas as pd
import numpy as np
import os
from pipeline.config import DATA_FOLDER

app = FastAPI()

@app.get("/orders")
def get_orders_data():
    # Serve orders CSV as JSON API
    file_path = os.path.join(DATA_FOLDER, "olist_orders_dataset.csv")
    df = pd.read_csv(file_path)
    df = df.replace({np.nan: None})

    return jsonable_encoder(df.to_dict(orient="records"))

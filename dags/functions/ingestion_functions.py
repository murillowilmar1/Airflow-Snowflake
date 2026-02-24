import pandas as pd
import os
from datetime import datetime


def generate_sample_csv():
    data = {
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Charlie"],
        "amount": [100, 200, 300],
        "created_at": [datetime.now()] * 3,
    }

    df = pd.DataFrame(data)

    path = "/opt/airflow/dags/ingestion/sample_data.csv"

    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_csv(path, index=False)

    print(f"CSV generated at {path}")
    return path
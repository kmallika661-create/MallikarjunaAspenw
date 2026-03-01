# import redis

# r = redis.Redis(host='172.22.159.187', port=6379)
# print(r.ping())  # Should print True


# import requests

# resp = requests.post("http://127.0.0.1:8000/jobs/ingest")
# print(resp.json())

# from sqlalchemy import create_engine

# DATABASE_URL = (
#     "mssql+pyodbc://@localhost:1433/YourDatabase"
#     "?driver=ODBC+Driver+18+for+SQL+Server&Trusted_Connection=yes&TrustServerCertificate=yes"
# )


# engine = create_engine(DATABASE_URL, echo=True)

# with engine.connect() as conn:
#     result = conn.execute("SELECT 1")
#     print(result.fetchone())


from sqlalchemy import create_engine

engine = create_engine(
    "postgresql+psycopg2://postgres:root@localhost:5432/mydatabase"
)

connection = engine.connect()
print("Connected successfully!")
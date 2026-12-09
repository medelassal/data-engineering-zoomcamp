import pandas as pd
from sqlalchemy import create_engine, text
from tqdm.auto import tqdm


# ==================================================
# 1. Data types
# ==================================================

dtype = {
    "VendorID": "Int64",
    "passenger_count": "Int64",
    "trip_distance": "float64",
    "RatecodeID": "Int64",
    "store_and_fwd_flag": "string",
    "PULocationID": "Int64",
    "DOLocationID": "Int64",
    "payment_type": "Int64",
    "fare_amount": "float64",
    "extra": "float64",
    "mta_tax": "float64",
    "tip_amount": "float64",
    "tolls_amount": "float64",
    "improvement_surcharge": "float64",
    "total_amount": "float64",
    "congestion_surcharge": "float64"
}

parse_dates = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime"
]


# ==================================================
# 2. Ingestion function
# ==================================================

def run():

    # Database configuration
    pg_user = 'root'
    pg_pass = 'root'
    pg_host = 'localhost'
    pg_port = 5432
    pg_db = 'ny_taxi'

    # Dataset configuration
    year = 2021
    month = 1

    target_table = 'yellow_taxi_data'
    chunksize = 100000

    # Dataset URL
    prefix = (
        'https://github.com/DataTalksClub/'
        'nyc-tlc-data/releases/download/yellow'
    )

    url = (
        f'{prefix}/'
        f'yellow_tripdata_{year}-{month:02d}.csv.gz'
    )

    # Database engine
    engine = create_engine(
        f'postgresql+psycopg://{pg_user}:{pg_pass}'
        f'@{pg_host}:{pg_port}/{pg_db}'
    )

    try:

        # Test database connection
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        print("Database connection successful.")

        # Initialize ingestion
        first = True
        total_rows = 0

        # Start transaction
        with engine.begin() as conn:

            # Create chunk iterator
            with pd.read_csv(
                url,
                dtype=dtype,
                parse_dates=parse_dates,
                chunksize=chunksize
            ) as df_iter:

                # Process chunks
                for df_chunk in tqdm(
                    df_iter,
                    desc="Ingesting data"
                ):

                    if df_chunk.empty:
                        continue

                    # Create table on first iteration
                    if first:

                        df_chunk.head(n=0).to_sql(
                            name=target_table,
                            con=conn,
                            schema='public',
                            if_exists='replace',
                            index=False
                        )

                        first = False

                        print("Table created.")

                    # Insert chunk
                    df_chunk.to_sql(
                        name=target_table,
                        con=conn,
                        schema='public',
                        if_exists='append',
                        index=False
                    )

                    total_rows += len(df_chunk)

                    print(
                        f"Inserted: {len(df_chunk):,} | "
                        f"Total: {total_rows:,}"
                    )

            # Validate ingestion
            if total_rows == 0:
                raise ValueError("No data ingested.")

            database_rows = conn.execute(
                text(
                    f'SELECT COUNT(*) '
                    f'FROM public."{target_table}"'
                )
            ).scalar_one()

            if database_rows != total_rows:
                raise ValueError("Row count mismatch.")

        # Successful transaction
        print("\nIngestion completed successfully.")
        print(f"Total processed: {total_rows:,}")
        print(f"Database rows: {database_rows:,}")

    finally:

        # Release database resources
        engine.dispose()


# ==================================================
# 3. Entry point
# ==================================================

if __name__ == '__main__':
    run()
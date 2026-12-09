import click
import pandas as pd
from sqlalchemy import create_engine, text, URL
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
# 2. Click integration
# ==================================================

@click.command()
@click.option('--pg-user', default='root', help='PostgreSQL user')
@click.option('--pg-pass', default='root', help='PostgreSQL password')
@click.option('--pg-host', default='localhost', help='PostgreSQL host')
@click.option('--pg-port', default=5432, type=int, help='PostgreSQL port')
@click.option('--pg-db', default='ny_taxi', help='PostgreSQL database')
@click.option('--year', default=2021, type=int, help='Dataset year')
@click.option('--month', default=1, type=click.IntRange(1, 12), help='Dataset month')
@click.option('--target-table', default='yellow_taxi_data', help='Target table')
@click.option('--chunksize', default=100000, type=click.IntRange(min=1), help='Chunk size')


# ==================================================
# 3. Ingestion function
# ==================================================

def run(
    pg_user,
    pg_pass,
    pg_host,
    pg_port,
    pg_db,
    year,
    month,
    target_table,
    chunksize
):

    # Dataset URL
    prefix = (
        'https://github.com/DataTalksClub/'
        'nyc-tlc-data/releases/download/yellow'
    )

    url = (
        f'{prefix}/'
        f'yellow_tripdata_{year}-{month:02d}.csv.gz'
    )

    # Database URL
    db_url = URL.create(
        drivername='postgresql+psycopg',
        username=pg_user,
        password=pg_pass,
        host=pg_host,
        port=pg_port,
        database=pg_db
    )

    # Database engine
    engine = create_engine(db_url)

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

            # Safely quote the table name
            quoted_table = (
                conn.dialect.identifier_preparer
                .quote_identifier(target_table)
            )

            # Count database rows
            database_rows = conn.execute(
                text(
                    f'SELECT COUNT(*) '
                    f'FROM public.{quoted_table}'
                )
            ).scalar_one()

            # Compare row counts
            if database_rows != total_rows:
                raise ValueError(
                    f"Row count mismatch: "
                    f"Expected {total_rows:,}, "
                    f"Found {database_rows:,}"
                )

        # Successful transaction
        print("\nIngestion completed successfully.")
        print(f"Total processed: {total_rows:,}")
        print(f"Database rows: {database_rows:,}")

    finally:

        # Release database resources
        engine.dispose()


# ==================================================
# 4. Entry point
# ==================================================

if __name__ == '__main__':
    run()
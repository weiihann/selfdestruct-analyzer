import os
import time
import re
from typing import List, Callable, Dict, Tuple
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()  # Loads variables from .env into the environment

username = os.getenv('XATU_CLICKHOUSE_USERNAME')
password = os.getenv('XATU_CLICKHOUSE_PASSWORD')
url = os.getenv('XATU_CLICKHOUSE_URL')
protocol = os.getenv('XATU_CLICKHOUSE_PROTOCOL')

db_url = f"clickhouse+http://{username}:{password}@{url}/default?protocol={protocol}"
engine = create_engine(db_url)

def create_accounts_destructs_local():
    return """
    CREATE TABLE IF NOT EXISTS default.accounts_destructs_local on cluster '{cluster}' (
        address String
    ) ENGINE = ReplicatedMergeTree(
        '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
        '{replica}'
    )
    ORDER BY address;
    """

def create_accounts_destructs():
    return """
        CREATE TABLE IF NOT EXISTS default.accounts_destructs on cluster '{cluster}' AS default.accounts_destructs_local
        ENGINE = Distributed('{cluster}', default, accounts_destructs_local, cityHash64(address));
    """

def create_tables():
    """Create the tables if they don't exist."""
    try:
        with engine.connect() as conn:
            # Create local table
            conn.execute(text(create_accounts_destructs_local()))
            conn.commit()
            print("Created local table accounts_destructs_local")

            # Create distributed table
            conn.execute(text(create_accounts_destructs()))
            conn.commit()
            print("Created distributed table accounts_destructs")
    except Exception as e:
        print(f"Tables might already exist or error creating: {e}")

def insert_batch(addresses: List[str], batch_num: int, total_batches: int):
    """Insert a batch of addresses into the database."""
    if not addresses:
        return

    # Convert addresses to lowercase
    addresses = [addr.lower() for addr in addresses]

    # Prepare values for batch insert
    values = ','.join([f"('{address}')" for address in addresses])
    query = f"INSERT INTO default.accounts_destructs (address) VALUES {values}"

    try:
        with engine.connect() as conn:
            conn.execute(text(query))
            conn.commit()
            print(f"Batch {batch_num}/{total_batches}: Inserted {len(addresses)} addresses")
    except Exception as e:
        print(f"Error inserting batch {batch_num}: {e}")
        raise

def main():
    # Check if the tables exist and create them if they don't
    create_tables()

    # Load the addresses from the unique_addrs.txt file
    print("Loading addresses from unique_addrs.txt...")
    addresses = []
    file_path = "data/unique_addrs.txt"

    try:
        with open(file_path, 'r') as f:
            addresses = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        print(f"Error: File {file_path} not found")
        return
    except Exception as e:
        print(f"Error reading file: {e}")
        return

    total_addresses = len(addresses)
    print(f"Loaded {total_addresses} addresses")

    # Insert the addresses in batches
    batch_size = 10000  # Adjust based on performance
    total_batches = (total_addresses + batch_size - 1) // batch_size

    print(f"Inserting addresses in {total_batches} batches of {batch_size} addresses each...")

    start_time = time.time()
    for i in range(0, total_addresses, batch_size):
        batch = addresses[i:i + batch_size]
        batch_num = (i // batch_size) + 1

        try:
            insert_batch(batch, batch_num, total_batches)
        except Exception as e:
            print(f"Failed to insert batch {batch_num}: {e}")
            print("Stopping insertion process")
            break

    elapsed_time = time.time() - start_time
    print(f"\nCompleted insertion in {elapsed_time:.2f} seconds")
    print(f"Average: {total_addresses / elapsed_time:.2f} addresses per second")

if __name__ == "__main__":
    main()


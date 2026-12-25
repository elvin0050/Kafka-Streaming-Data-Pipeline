
import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


def get_connection():
    """
    Create and return a PostgreSQL connection.
    """

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        dbname=os.getenv("POSTGRES_DB", "streaming_db"),
        user=os.getenv("POSTGRES_USER", "streaming_user"),
        password=os.getenv("POSTGRES_PASSWORD")
    )


if __name__ == "__main__":
    connection = None

    try:
        connection = get_connection()
        print("PostgreSQL connection successful!")

    except Exception as error:
        print(f"Database connection failed: {error}")

    finally:
        if connection:
            connection.close()

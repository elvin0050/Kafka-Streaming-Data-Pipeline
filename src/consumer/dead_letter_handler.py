
from psycopg2.extras import Json

from src.database.db_connection import get_connection


def save_dead_letter(event, error_reason):
    """
    Save an invalid event to PostgreSQL.
    """

    connection = None

    try:
        connection = get_connection()

        with connection.cursor() as cursor:
            event_id = (
                event.get("event_id")
                if isinstance(event, dict)
                else None
            )

            cursor.execute(
                """
                INSERT INTO dead_letter_events (
                    event_id,
                    raw_event,
                    error_reason
                )
                VALUES (%s, %s, %s)
                """,
                (
                    event_id,
                    Json(event),
                    error_reason
                )
            )

        connection.commit()
        return True

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if connection:
            connection.close()

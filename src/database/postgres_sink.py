
from psycopg2.extras import Json
from src.database.db_connection import get_connection



def process_event_transactionally(event, result):
    """
    Atomically:
    1. Deduplicate the event.
    2. Save all closed windows.
    3. Save late events or the active aggregate.
    4. Persist the maximum event timestamp.
    """

    connection = None

    try:
        connection = get_connection()

        with connection.cursor() as cursor:

            # Step 1: Deduplication
            cursor.execute(
                """
                INSERT INTO processed_events (event_id)
                VALUES (%s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (event["event_id"],)
            )

            inserted = cursor.fetchone()

            if inserted is None:
                connection.commit()
                return "duplicate"

            # Step 2: Always save closed windows
            for window in result["closed_windows"]:
                _save_aggregate(cursor, window, is_closed=True)

            # Step 3: Save late event or active aggregate
            if result["status"] == "late":

                cursor.execute(
                    """
                    INSERT INTO late_events (
                        event_id,
                        entity_id,
                        event_timestamp,
                        value
                    )
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event["event_id"],
                        event["entity_id"],
                        event["event_timestamp"],
                        float(event["value"])
                    )
                )

            elif result["aggregate"] is not None:

                _save_aggregate(
                    cursor,
                    result["aggregate"],
                    is_closed=False
                )

            # Step 4: Persist maximum event timestamp
            cursor.execute(
                """
                INSERT INTO stream_state (
                    state_key,
                    max_event_timestamp
                )
                VALUES (%s, %s)
                ON CONFLICT (state_key)
                DO UPDATE SET
                    max_event_timestamp = GREATEST(
                        stream_state.max_event_timestamp,
                        EXCLUDED.max_event_timestamp
                    ),
                    updated_at = NOW()
                """,
                (
                    "sensor-events",
                    result["max_event_timestamp"]
                )
            )

        connection.commit()
        return "processed"

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if connection:
            connection.close()

    """
    Atomically:
    1. Deduplicate the event.
    2. Save late events or window aggregates.
    3. Persist the watermark.
    4. Commit all database changes together.
    """

    connection = None

    try:
        connection = get_connection()

        with connection.cursor() as cursor:

            # Step 1: Deduplication
            cursor.execute(
                """
                INSERT INTO processed_events (event_id)
                VALUES (%s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (event["event_id"],)
            )

            inserted = cursor.fetchone()

            if inserted is None:
                connection.commit()
                return "duplicate"

            # Step 2: Save late event
            if result["status"] == "late":
                cursor.execute(
                    """
                    INSERT INTO late_events (
                        event_id,
                        entity_id,
                        event_timestamp,
                        value
                    )
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event["event_id"],
                        event["entity_id"],
                        event["event_timestamp"],
                        float(event["value"])
                    )
                )

            else:
                # Step 3: Save closed windows
                for window in result["closed_windows"]:
                    _save_aggregate(cursor, window, is_closed=True)

                # Step 4: Save current aggregate
                if result["aggregate"] is not None:
                    _save_aggregate(
                        cursor,
                        result["aggregate"],
                        is_closed=False
                    )

            # Step 5: Persist watermark
            cursor.execute(
                """
                INSERT INTO stream_state (
                    state_key,
                    max_event_timestamp
                )
                VALUES (%s, %s)
                ON CONFLICT (state_key)
                DO UPDATE SET
                    max_event_timestamp = GREATEST(
                        stream_state.max_event_timestamp,
                        EXCLUDED.max_event_timestamp
                    ),
                    updated_at = NOW()
                """,
                ("sensor-events", result["max_event_timestamp"])
            )

        connection.commit()
        return "processed"

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if connection:
            connection.close()


def _save_aggregate(cursor, aggregate, is_closed):
    value_sum = (
        aggregate["average_value"] * aggregate["event_count"]
    )

    cursor.execute(
        """
        INSERT INTO window_aggregates (
            entity_id,
            window_start,
            window_end,
            event_count,
            average_value,
            value_sum,
            is_closed
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (entity_id, window_start)
        DO UPDATE SET
            window_end = EXCLUDED.window_end,
            event_count = EXCLUDED.event_count,
            average_value = EXCLUDED.average_value,
            value_sum = EXCLUDED.value_sum,
            is_closed = EXCLUDED.is_closed,
            updated_at = NOW()
        """,
        (
            aggregate["entity_id"],
            aggregate["window_start"],
            aggregate["window_end"],
            aggregate["event_count"],
            aggregate["average_value"],
            value_sum,
            is_closed
        )
    )


def save_dead_letter(event, error_reason):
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
                (event_id, Json(event), error_reason)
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

def load_stream_state():
    connection = None

    try:
        connection = get_connection()

        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT max_event_timestamp
                FROM stream_state
                WHERE state_key = %s
            """, ("sensor-events",))

            row = cursor.fetchone()
            max_event_timestamp = row[0] if row else None

            cursor.execute("""
                SELECT
                    entity_id,
                    window_start,
                    window_end,
                    event_count,
                    value_sum
                FROM window_aggregates
                WHERE is_closed = FALSE
            """)

            rows = cursor.fetchall()

        windows = {}

        for row in rows:
            entity_id, start, end, count, value_sum = row
            start_timestamp = start.timestamp()

            key = f"{entity_id}|{int(start_timestamp)}"

            windows[key] = {
                "entity_id": entity_id,
                "window_start": start_timestamp,
                "window_end": end.timestamp(),
                "event_count": count,
                "value_sum": float(value_sum)
            }

        return {
            "max_event_timestamp": (
                max_event_timestamp.timestamp()
                if max_event_timestamp else None
            ),
            "windows": windows
        }

    finally:
        if connection:
            connection.close()
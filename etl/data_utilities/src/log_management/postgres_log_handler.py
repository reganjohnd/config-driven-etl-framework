import logging
from datetime import datetime
from typing import Optional, Dict, Any
from resource_handler.aws.postgres import PostgresClient
import psycopg2.extras

"""
Recommended PostgreSQL table schema:

CREATE TABLE etl_logs (
    id SERIAL PRIMARY KEY,
    created_at TIMESTAMP NOT NULL,
    level VARCHAR(16) NOT NULL,
    logger VARCHAR(128),
    message TEXT NOT NULL,
    module VARCHAR(128),
    func_name VARCHAR(128),
    line_number INT,
    process VARCHAR(64),
    thread VARCHAR(64),
    extra JSONB
);
"""

class PostgresLogHandler(logging.Handler):
    """
    Logging handler that writes log records to a PostgreSQL table using PostgresClient.
    """
    def __init__(self, pg_client: PostgresClient, table: str = 'etl_logs', extra_fields: Optional[list] = None):
        super().__init__()
        self.pg_client = pg_client
        self.table = table
        self.extra_fields = extra_fields or []

    def emit(self, record: logging.LogRecord) -> None:
        try:
            log_entry = self.format_record(record)
            # Wrap 'extra' field with psycopg2.extras.Json for JSONB columns
            if 'extra' in log_entry:
                log_entry['extra'] = psycopg2.extras.Json(log_entry['extra'])
            columns = ', '.join(log_entry.keys())
            values_template = ', '.join(['%s'] * len(log_entry))
            sql = f"INSERT INTO {self.table} ({columns}) VALUES ({values_template})"
            with self.pg_client._get_connection(auto_commit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(sql, list(log_entry.values()))
        except Exception as e:
            # Fallback to stderr if DB logging fails
            print(f"Failed to log to Postgres: {e}")

    def format_record(self, record: logging.LogRecord) -> Dict[str, Any]:
        # Standard fields
        log_entry = {
            'created_at': datetime.utcfromtimestamp(record.created),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'module': record.module,
            'func_name': record.funcName,
            'line_number': record.lineno,
            'process': record.processName,
            'thread': record.threadName,
            'extra': self._extract_extra(record)
        }
        return log_entry

    def _extract_extra(self, record: logging.LogRecord) -> Dict[str, Any]:
        # Exclude standard LogRecord attributes
        standard = set(vars(logging.LogRecord('', '', '', 0, '', (), None)))
        return {k: v for k, v in record.__dict__.items() if k not in standard}

    def close(self):
        # Do not close the PostgresClient connection here; let the client manage its own lifecycle
        super().close()

def setup_postgres_logger(name: str, pg_client: PostgresClient, table: str = 'etl_logs', level: int = logging.INFO) -> logging.Logger:
    """
    Set up a logger that writes to PostgreSQL using PostgresClient.
    Args:
        name: Logger name
        pg_client: PostgresClient instance
        table: Table name
        level: Logging level
    Returns:
        logging.Logger
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)
    handler = PostgresLogHandler(pg_client=pg_client, table=table)
    logger.addHandler(handler)
    return logger

if __name__ == "__main__":
    import time
    import random
    import string
    from resource_handler.aws.postgres import PostgresClient

    # Initialize PostgresClient with correct parameters
    pg_client = PostgresClient(
        dbname='df_analytics',
        user='regan',
        password='',
        host='df-analytics.cdwuwos88smh.af-south-1.rds.amazonaws.com',
        port=5432,
        use_direct_connection=True
    )
    TEST_TABLE = 'logging.etl_logs'

    # Create a unique test message
    unique_id = ''.join(random.choices(string.ascii_letters + string.digits, k=8))
    test_message = f"Test log message {unique_id}"

    # Set up logger
    logger = setup_postgres_logger('test_logger', pg_client, table=TEST_TABLE, level=logging.INFO)

    # Log the test message
    logger.info(test_message, extra={'test_run': True})

    # Wait briefly to ensure the log is written
    time.sleep(1)

    # Query the table to check for the log entry
    with pg_client._get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT message, extra FROM {TEST_TABLE} WHERE message = %s ORDER BY created_at DESC LIMIT 1", (test_message,))
            row = cur.fetchone()
            if row:
                print(f"SUCCESS: Log entry found: message={row[0]}, extra={row[1]}")
            else:
                print("FAILURE: Log entry not found.") 
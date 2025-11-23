"""
Amplitude Raw ETL - Extract raw event data from Amplitude Export API into PostgreSQL.
"""

import json
from typing import List, Dict, Any, Tuple
from datetime import datetime, timedelta
import pandas as pd
from psycopg2.extras import Json
from ..base.raw_etl import RawETL
from resource_handler.aws.postgres import PostgresClient


class AmplitudeETL(RawETL):
    """
    ETL class for extracting raw event data from Amplitude Export API.
    
    This class handles:
    - Extraction of yesterday's events from Amplitude Export API
    - Minimal transformation (NDJSON -> DataFrame with JSONB column)
    - Loading into raw.amplitude_raw_events table
    """
    
    def __init__(self, config: PostgresClient):
        """
        Initialize AmplitudeETL instance.
        
        Args:
            config: PostgresClient instance for database operations
        """
        super().__init__(
            config=config,
            source_system='amplitude',
            target_table='amplitude_raw_events',
            target_schema='raw'
        )
        self._init_amplitude_client()
    
    def _init_amplitude_client(self):
        """
        Initialize Amplitude client from configuration.
        
        Retrieves API credentials and settings from ConfigManager and creates
        an AmplitudeClient instance for API interactions.
        """
        try:
            # Get Amplitude configuration from config manager
            amp_config = self.config_manager.get_section_config('amplitude')
            
            # Import AmplitudeClient
            from resource_handler.amplitude.amplitude_client import AmplitudeClient
            
            # Initialize client
            self.amplitude_client = AmplitudeClient(
                api_key=amp_config['api_key'],
                secret_key=amp_config['secret_key'],
                environment=amp_config.get('environment', 'local'),
                deployment=amp_config.get('deployment', 'dev')
            )
            
            self.logger.info("Amplitude client initialized successfully")
            
        except Exception as e:
            self.logger.error(f"Failed to initialize Amplitude client: {str(e)}")
            raise
    
    def _get_date_range(self) -> Tuple[str, str]:
        """
        Get date range for yesterday's events.
        
        Returns:
            Tuple[str, str]: (start_date, end_date) in format YYYYMMDDTHH
        """
        yesterday = datetime.now() - timedelta(days=1)
        start = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
        end = yesterday.replace(hour=23, minute=59, second=59, microsecond=0)
        
        start_str = start.strftime('%Y%m%dT%H')
        end_str = end.strftime('%Y%m%dT%H')
        
        self.logger.info(f"Date range: {start_str} to {end_str}")
        
        return (start_str, end_str)
    
    def extract(self) -> List[Dict[str, Any]]:
        """
        Extract raw event data from Amplitude Export API.
        
        Downloads ZIP file from Export API, extracts gzipped JSONL files,
        and parses into a list of event dictionaries.
        Uses retry logic for handling transient failures.
        
        Returns:
            List[Dict[str, Any]]: List of event dictionaries
            
        Raises:
            Exception: If extraction fails after all retry attempts
        """
        start_date, end_date = self._get_date_range()
        
        def fetch_data():
            self.logger.info(f"Fetching data from Amplitude Export API...")
            
            # Based on test_export_api.py, we need to make direct API call
            # using the client's base_url and auth_header properties
            try:
                import requests
                import io
                import zipfile
                import gzip
                
                # Construct Export API URL
                url = f"{self.amplitude_client.base_url}/export"
                params = {"start": start_date, "end": end_date}
                
                self.logger.info(f"Calling {url} with params: {params}")
                
                # Make API request
                response = requests.get(
                    url,
                    headers=self.amplitude_client.auth_header,
                    params=params,
                    timeout=self.amplitude_client.timeout_seconds,
                    verify=False,  # Match test_export_api.py
                    stream=True
                )
                
                if response.status_code != 200:
                    raise Exception(f"Export API failed with status {response.status_code}: {response.text[:500]}")
                
                self.logger.info(f"Successfully received response from Export API")
                
                # Read ZIP file content
                zip_buffer = io.BytesIO()
                for chunk in response.iter_content(1024*1024):
                    if chunk:
                        zip_buffer.write(chunk)
                
                zip_bytes = zip_buffer.getvalue()
                self.logger.info(f"Downloaded {len(zip_bytes)} bytes")
                
                # Extract and parse events from ZIP
                events = []
                with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
                    for member in zf.infolist():
                        if not member.filename.endswith('.gz'):
                            continue
                        
                        self.logger.info(f"Processing {member.filename}")
                        
                        with zf.open(member, 'r') as zfile:
                            with gzip.GzipFile(fileobj=io.BytesIO(zfile.read())) as gz:
                                for raw_line in gz:
                                    try:
                                        event = json.loads(raw_line.decode('utf-8'))
                                        events.append(event)
                                    except Exception as e:
                                        self.logger.warning(f"Failed to parse JSON line: {e}")
                                        continue
                
                self.logger.info(f"Successfully extracted {len(events)} events")
                return events
                
            except Exception as e:
                self.logger.error(f"Error calling Amplitude Export API: {str(e)}")
                raise
        
        # Use retry logic for API call
        return self._retry_with_backoff(fetch_data, max_retries=5, base_delay=2.0)
    
    def transform(self, data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Transform extracted event data into DataFrame with JSONB column.
        
        Minimal transformation - just wraps each event dictionary in
        psycopg2.extras.Json adapter for proper JSONB insertion.
        
        Note: We only include columns that should be inserted.
        The 'id' column is auto-generated (PRIMARY KEY with SERIAL).
        The 'insert_id' column is a GENERATED column - PostgreSQL won't allow INSERT into it.
        
        Args:
            data: List of event dictionaries from Amplitude Export API
            
        Returns:
            pd.DataFrame: DataFrame with ingestion_timestamp and raw JSONB columns
        """
        self.logger.info(f"Transforming {len(data)} events...")
        
        # Create DataFrame with ONLY the columns we want to INSERT
        # Do NOT include 'id' (auto-generated) or 'insert_id' (generated column)
        df = pd.DataFrame({
            'ingestion_timestamp': [datetime.now()] * len(data),
            'raw': [Json(event) for event in data]  # Json adapter handles JSONB casting
        })
        
        self.logger.info(f"Transformation complete: {len(df)} records prepared for loading")
        
        return df
    
    def load(self, data: pd.DataFrame) -> bool:
        """
        Load transformed data into raw.amplitude_raw_events table.
        
        Override parent load method to handle the generated column issue.
        The insert_id column is a GENERATED column in PostgreSQL, so we must
        exclude it from the INSERT statement.
        
        Args:
            data: Transformed DataFrame with only insertable columns
            
        Returns:
            bool: True if load successful, False otherwise
        """
        try:
            from psycopg2.extras import execute_values
            
            self.logger.info(f"Loading {len(data)} records to {self.target_schema}.{self.target_table}")
            self.logger.info(f"Columns to insert: {data.columns.tolist()}")
            
            # Get column list from DataFrame (not from database)
            # This ensures we don't try to INSERT into generated columns
            columns = data.columns.tolist()
            columns_list = ', '.join(columns)
            
            # Prepare INSERT query
            insert_query = f"INSERT INTO {self.target_schema}.{self.target_table} ({columns_list}) VALUES %s"
            
            # Insert in batches
            batch_size = 1000
            for i in range(0, len(data), batch_size):
                batch = data.iloc[i:i + batch_size]
                values = [tuple(x) for x in batch[columns].values]
                
                try:
                    with self.postgres_client._get_connection() as conn:
                        with conn.cursor() as cur:
                            execute_values(cur, insert_query, values)
                            conn.commit()
                except Exception as e:
                    self.logger.error(f"Failed to insert batch: {str(e)}")
                    raise
            
            self.logger.info(f"Successfully loaded {len(data)} records to {self.target_schema}.{self.target_table}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error loading data: {str(e)}")
            import traceback
            self.logger.error(traceback.format_exc())
            return False
    
    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate transformed data before loading.
        
        For Amplitude raw data, validation is minimal:
        - Check that data is not empty
        - Log to data_issues.issue_log if no data extracted
        
        Args:
            data: Transformed DataFrame
            
        Returns:
            bool: True if validation passes, False otherwise
        """
        # Use parent class validation (checks for empty data)
        validation_passed = super().validate(data)
        
        if validation_passed:
            self.logger.info(f"Validation passed: {len(data)} events ready for loading")
        else:
            self.logger.error("Validation failed: No events extracted from Amplitude")
        
        return validation_passed


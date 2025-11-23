from typing import Dict, Any, List, Optional
import pandas as pd
from datetime import datetime
import logging
from .base_etl import BaseETL
from abc import ABC, abstractmethod
from resource_handler.aws.postgres import PostgresClient
from data_utilities.src.configurations.config_manager import ConfigManager
import numpy as np

class StagingToAnalyticsETL(BaseETL[pd.DataFrame, pd.DataFrame], ABC):
    """ETL class for transforming staging data into analytics tables"""
    
    def __init__(self, config: PostgresClient, table_name: str):
        super().__init__(config)
        self.table_name = table_name
        self.source_config = self._load_source_config(table_name)
    
    def _load_source_config(self, table_name: str) -> Dict[str, Any]:
        """Dynamically build source config for analytics ETL, using load_date_id for fact tables and load_date for dimension tables."""
        analytics_config = self.config_manager.get_analytics_config(table_name)
        schema = analytics_config.get('schema')
        table = analytics_config.get('table')
        source_table = analytics_config.get('source_table')
        target_type = analytics_config.get('target_type', 'fact_table')
        
        if not source_table:
            raise ValueError(f"No source_table specified for analytics table: {table_name}")

        # Get staging table config for columns
        staging_table_name = source_table.split('.')[-1]
        staging_config = self.config_manager.get_table_config(staging_table_name, 'staging_tables')
        columns = staging_config.get('columns')
        if not columns:
            raise ValueError(f"No columns specified for staging table: {staging_table_name}")

        # Check if incremental loading is enabled for this table
        incremental_load = analytics_config.get('incremental_load', False)
        
        if incremental_load:
            # Use appropriate date column based on table type
            if target_type == 'dimension_table':
                # Dimension tables use load_date_id (integer format)
                max_date_query = f"SELECT MAX(load_date_id) as max_date FROM {schema}.{table}"
            else:
                # Fact tables use load_date_id
                max_date_query = f"SELECT MAX(load_date_id) as max_date FROM {schema}.{table}"
            
            max_date_result = self.postgres_client.query_database(max_date_query)
            max_date = max_date_result['max_date'].iloc[0] if max_date_result is not None else None

            # Build WHERE clause for staging table using load_date
            if max_date is not None:
                # Convert max_date (int YYYYMMDD or str) to date string for SQL
                max_date_str = str(max_date)
                if len(max_date_str) == 8 and max_date_str.isdigit():
                    # Convert to 'YYYY-MM-DD' format
                    max_date_sql = f"'{datetime.strptime(max_date_str, '%Y%m%d').date()}'"
                else:
                    # Already a date string or other format, just quote
                    max_date_sql = f"'{max_date_str}'"
                where_clause = f"WHERE load_date > {max_date_sql}"
            else:
                where_clause = ""
        else:
            # Full data replacement - extract all data
            where_clause = ""

        sql_query = f"""
            SELECT {', '.join(columns)}
            FROM {source_table}
            {where_clause}
        """

        return {
            'source_type': 'database',
            'source_config': {
                'query': sql_query
            },
            'schema': schema,
            'table': table
        }

    def _validate_timestamp(self, value: Any) -> Optional[datetime]:
        """Validate timestamp values"""
        if value is None:
            return None
        try:
            if isinstance(value, str):
                return datetime.fromisoformat(value)
            elif isinstance(value, datetime):
                return value
            return None
        except (ValueError, TypeError):
            return None

    def validate_person_numbers(self, data: pd.DataFrame, person_number_column: str = 'person_number') -> tuple:
        """
        Validate person numbers in the data.
        
        Args:
            data: DataFrame containing person numbers to validate
            person_number_column: Name of the column containing person numbers
            
        Returns:
            tuple: (is_valid, failure_details) where failure_details is a list of dicts with failure info
        """
        try:
            failure_details = []
            
            # Check for non-positive person numbers
            if data is not None and (data[person_number_column] <= 0).any():
                invalid_rows = data[data[person_number_column] <= 0]
                for idx, row in invalid_rows.iterrows():
                    failure_details.append({
                        'event_id': row.get('event_id', None),
                        'person_number': row[person_number_column]
                    })
                self.logger.error("Invalid person numbers found (must be positive)")
                return False, failure_details
            
            # Validate person numbers exist in staging persons table
            valid_person_numbers = self.postgres_client.query_database(
                "SELECT DISTINCT person_number FROM staging.stg_persons"
            )
            self.logger.debug(f"Fetched person numbers: {valid_person_numbers}")
            if valid_person_numbers is not None:
                # Convert to int to ensure consistent data types for comparison
                valid_person_numbers = set(valid_person_numbers['person_number'].astype(int).tolist())
                self.logger.debug(f"Valid person numbers set (first 5): {list(valid_person_numbers)[:5]}")
                self.logger.debug(f"Valid person numbers types: {[type(x) for x in list(valid_person_numbers)[:5]]}")
            else:
                self.logger.error("Failed to fetch valid person numbers from database.")
                return False, failure_details
            
            # Convert the data person numbers to int as well for consistent comparison
            data_person_numbers = set(data[person_number_column].astype(int).unique())
            self.logger.debug(f"Data person numbers set (first 5): {list(data_person_numbers)[:5]}")
            self.logger.debug(f"Data person numbers types: {[type(x) for x in list(data_person_numbers)[:5]]}")
            invalid_person_numbers = data_person_numbers - valid_person_numbers
            
            if invalid_person_numbers:
                # Find the rows with invalid person numbers
                invalid_rows = data[data[person_number_column].astype(int).isin(invalid_person_numbers)]
                for idx, row in invalid_rows.iterrows():
                    failure_details.append({
                        'event_id': row.get('event_id', None),
                        'person_number': row[person_number_column]
                    })
                self.logger.error(f"Found person numbers that don't exist in staging.stg_persons table: {invalid_person_numbers}")
                return False, failure_details
                
            return True, failure_details
            
        except Exception as e:
            self.logger.error(f"Failed to validate person numbers: {str(e)}")
            return False, []

    def validate_group_codes(self, data: pd.DataFrame, group_code_column: str = 'group_code') -> bool:
        """
        Validate group codes in the data.
        
        Args:
            data: DataFrame containing group codes to validate
            group_code_column: Name of the column containing group codes
            
        Returns:
            bool: True if all group codes are valid
        """
        try:
            # Check for proper group code format (3 characters)
            if data is not None and not (data[group_code_column].str.len() == 3).all():
                self.logger.error("Invalid group code length (must be 3 characters)")
                return False
            
            # Validate group codes exist in staging groups table
            valid_group_codes = self.postgres_client.query_database(
                "SELECT DISTINCT group_code FROM staging.stg_groups"
            )
            self.logger.debug(f"Fetched group codes: {valid_group_codes}")
            if valid_group_codes is not None:
                valid_group_codes = set(valid_group_codes['group_code'].str.upper().tolist())
            else:
                self.logger.error("Failed to fetch valid group codes from database.")
                return False
            invalid_group_codes = set(data[group_code_column].str.upper().unique()) - valid_group_codes
            
            if invalid_group_codes:
                self.logger.error(f"Found group codes that don't exist in staging.stg_groups table: {invalid_group_codes}")
                return False
                
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to validate group codes: {str(e)}")
            return False

    def extract(self) -> pd.DataFrame:

        """Extract data from analytics source (staging table)."""
        try:
            if self.source_config['source_type'] == 'database':
                sql_query = self.source_config['source_config']['query']
                df = self.postgres_client.query_database(sql_query)
                if df is None:
                    return pd.DataFrame()
                return df
            else:
                raise ValueError(f"Unsupported source type: {self.source_config['source_type']}")
        except Exception as e:
            self.logger.error(f"Error extracting data: {str(e)}")
            raise

    def transform(self, data: pd.DataFrame) -> pd.DataFrame:
        """Transform the extracted data for analytics loading (structure and values in one step)"""
        try:
            # Combine structure and value transformations here
            # (Move logic from transform_structure and transform_values into this method)
            # Example: (pseudo-code, actual logic should be copied from the two methods)
            # 1. Structure transformation (rename columns, add/drop columns, etc.)
            # 2. Value transformation (clean/convert values, lookups, etc.)
            # ...
            # For now, just return data as a placeholder
            return data
        except Exception as e:
            self.logger.error(f"Error transforming data: {str(e)}")
            raise
    
    def load(self, data: pd.DataFrame) -> bool:
        """
        Load transformed data into analytics table
        """
        try:
            self.logger.info(
                f"Starting Load process for table {self.table_name}",
                extra={
                    'table_name': self.table_name,
                    'batch_id': getattr(self, 'batch_id', None)
                }
            )
            
            print(f"[DEBUG] Load method called with {len(data)} records")
            print(f"[DEBUG] Data columns: {data.columns.tolist()}")
            print(f"[DEBUG] Data types: {data.dtypes}")
            
            # Now convert to object dtype and handle any remaining null values
            data = data.astype(object).where(pd.notnull(data), None)

            # Get schema and table name from analytics config
            table_config = self.config_manager.get_analytics_config(self.table_name)
            schema = table_config.get('schema')
            table_name = table_config.get('table')
            if not schema or not table_name:
                raise ValueError("No schema or table specified in analytics configuration")

            print(f"[DEBUG] Loading to {schema}.{table_name}")

            # Check if incremental loading is enabled for this table
            incremental_load = table_config.get('incremental_load', False)
            
            if not incremental_load:
                # For full data replacement, use the PostgresClient's replace_table method
                # This uses TRUNCATE + INSERT which preserves schema, indexes, and constraints
                self.logger.info(f"Replacing all data in table {schema}.{table_name}")
                self.postgres_client.replace_table(
                    df=data,
                    table_name=table_name,
                    schema=schema,
                    use_s3=False,  # Force direct database inserts
                    batch_size=100000
                )
            else:
                # For incremental loading, use append mode
                self.postgres_client.load_dataframe(
                    df=data,
                    table_name=table_name,
                    schema=schema,
                    use_s3=False,  # Force direct database inserts
                    avoid_duplicates=True,  # Avoid duplicates in incremental mode
                    batch_size=100000
                )

            self.logger.info(f"Successfully loaded {len(data)} records to {schema}.{table_name}")
            print(f"[DEBUG] Load completed successfully")
            return True
        except Exception as e:
            self.logger.error(f"Error loading data: {str(e)}")
            print(f"[DEBUG] Load failed with error: {str(e)}")
            import traceback
            traceback.print_exc()
            return False

    def validate(self, data: pd.DataFrame) -> bool:
        """Default validation method. Subclasses can override for custom validation."""
        return True

    def run(self) -> bool:
        """Run complete ETL process"""
        try:
            self.logger.info(
                f"Starting StagingToAnalyticsETL process for table {self.table_name}",
                extra={
                    'table_name': self.table_name,
                    'batch_id': getattr(self, 'batch_id', None)
                }
            )
            self.logger.info(f"Starting ETL process with batch ID: {self.batch_id}")

            # Extract
            self.logger.info("Extracting data...")
            data = self.extract()

            # Transform
            self.logger.info("Transforming data...")
            transformed = self.transform(data)

            # Validate and log failures but continue
            self.logger.info("Validating data...")
            validation_passed = self.validate(transformed)
            if not validation_passed:
                self.logger.warning("Data validation found issues - continuing with ETL process")

            # Load
            self.logger.info("Loading data...")
            success = self.load(transformed)

            if success:
                self.logger.info("ETL process completed successfully")
            else:
                self.logger.error("ETL process failed during loading")

            return success
        except Exception as e:
            self.logger.error(f"ETL process failed: {str(e)}")
            return False

from typing import Dict, Any, List, Optional
import pandas as pd
from datetime import datetime
import logging
from .base_etl import BaseETL
from abc import ABC, abstractmethod
from resource_handler.aws.postgres import PostgresClient
from data_utilities.src.configurations.config_manager import ConfigManager
import numpy as np
from data_utilities.src.log_management.postgres_log_handler import setup_postgres_logger

class RawToStagingETL(BaseETL[Dict[str, Any], pd.DataFrame], ABC):
    """ETL class for loading raw data into staging tables"""
    
    def __init__(self, config: PostgresClient, table_name: str):
        super().__init__(config)
        self.table_name = table_name
        self.source_config = self._load_source_config(table_name)
        self.postgres_client = config
        # Get log table and schema from config
        logging_config = self.config_manager.get_logging_config()
        pg_log_config = logging_config.get('postgres', {})
        log_schema = pg_log_config.get('schema', 'public')
        log_table = pg_log_config.get('table', 'etl_logs')
        full_log_table = f"{log_schema}.{log_table}"
        print(f"[DEBUG] Logging to table: {full_log_table}")
        # Set up Postgres logger
        self.pg_logger = setup_postgres_logger(
            name=f"pg_etl_{table_name}",
            pg_client=self.postgres_client,
            table=full_log_table,
            level=logging.INFO
        )
    
    def _load_source_config(self, table_name: str) -> Dict[str, Any]:
        """Load source configuration using config manager"""
        # Get staging table config
        staging_config = self.config_manager.get_table_config(table_name, 'staging_tables')
        if not staging_config:
            raise ValueError(f"No staging configuration found for table: {table_name}")
        
        # Get source table name from staging config
        source_table = staging_config.get('source_table')
        if not source_table:
            raise ValueError(f"No source table specified for staging table: {table_name}")
        
        # Get raw table config
        source_name = source_table.split('.')[-1]  # Get table name without schema
        raw_config = self.config_manager.get_table_config(source_name, 'raw_tables')
        if not raw_config:
            raise ValueError(f"No raw configuration found for source table: {source_name}")
        
        # Check if incremental loading is enabled for this table
        incremental_load = staging_config.get('incremental_load', False)
        
        if incremental_load:
            # Get max load_date from staging table for incremental loading
            db_config = self.config_manager.get_table_config(section='staging_tables', table_name=table_name)
            schema = db_config.get('schema')
            if not schema:
                raise ValueError("No schema specified in database configuration")
                
            max_date_query = f"SELECT MAX(load_date) as max_date FROM {schema}.{table_name}"
            max_date_result = self.postgres_client.query_database(max_date_query)
            max_date = max_date_result['max_date'].iloc[0]
            
            # Handle case where staging table is empty
            if max_date is not None:
                where_clause = f"WHERE load_date > '{max_date}'"
            else:
                where_clause = ""  # No filter, extract all data
        else:
            # Full data replacement - extract all data
            where_clause = ""
        
        return {
            'source_type': 'database',
            'source_config': {
                'query': f"""
                SELECT {', '.join(raw_config['columns'])}
                FROM {source_table}
                {where_clause}
                """
            }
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

    def validate_person_numbers(self, data: pd.DataFrame, person_number_column: str = 'person_number') -> bool:
        """
        Validate person numbers in the data.
        
        Args:
            data: DataFrame containing person numbers to validate
            person_number_column: Name of the column containing person numbers
            
        Returns:
            bool: True if all person numbers are valid
        """
        try:
            # Check for non-positive person numbers
            if (data[person_number_column] <= 0).any():
                self.logger.error("Invalid person numbers found (must be positive)")
                return False
            
            # Validate person numbers exist in source_person table
            valid_person_numbers = self.postgres_client.execute_query(
                "SELECT DISTINCT person_number FROM mcdm.dfly_person"
            )
            valid_person_numbers = set(valid_person_numbers['person_number'].tolist())
            invalid_person_numbers = set(data[person_number_column].unique()) - valid_person_numbers
            
            if invalid_person_numbers:
                self.logger.error(f"Found person numbers that don't exist in source_person table: {invalid_person_numbers}")
                return False
                
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to validate person numbers: {str(e)}")
            return False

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
            if not (data[group_code_column].str.len() == 3).all():
                self.logger.error("Invalid group code length (must be 3 characters)")
                return False
            
            # Validate group codes exist in dfly_groups table
            valid_group_codes = self.postgres_client.execute_query(
                "SELECT DISTINCT group_code FROM mcdm.dfly_groups"
            )
            valid_group_codes = set(valid_group_codes['group_code'].str.upper().tolist())
            invalid_group_codes = set(data[group_code_column].str.upper().unique()) - valid_group_codes
            
            if invalid_group_codes:
                self.logger.error(f"Found group codes that don't exist in source_groups table: {invalid_group_codes}")
                return False
                
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to validate group codes: {str(e)}")
            return False

    def validate_and_standardize_gender(self, data: pd.DataFrame, gender_column: str = 'gender') -> bool:
        """
        Validate and standardize gender values in the data.
        
        Args:
            data: DataFrame containing gender values to validate
            gender_column: Name of the column containing gender values
            
        Returns:
            bool: True if all gender values are valid after standardization
        """
        try:
            # Convert to uppercase and strip whitespace
            data[gender_column] = data[gender_column].str.upper().str.strip()
            
            # Replace empty/None values with 'UNKNOWN'
            data[gender_column] = data[gender_column].fillna('UNKNOWN')
            
            # Validate gender values
            valid_genders = {'M', 'F', 'UNKNOWN'}
            invalid_genders = set(data[gender_column].unique()) - valid_genders
            
            if invalid_genders:
                self.logger.error(f"Found invalid gender values: {invalid_genders}")
                return False
                
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to validate gender values: {str(e)}")
            return False

    def extract(self) -> Dict[str, Any]:
        """Extract raw data from source"""
        try:
            if self.source_config['source_type'] == 'database':
                # Get SQL query from config
                sql_query = self.source_config['source_config']['query']

                print(sql_query)
                
                # Execute query and get results as DataFrame
                df = self.postgres_client.query_database(sql_query)
                
                # Convert DataFrame to list of dictionaries for consistency
                data = df.to_dict('records')
                return {'data': data, 'source_type': 'database'}
            
            else:
                raise ValueError(f"Unsupported source type: {self.source_config['source_type']}")
                
        except Exception as e:
            self.logger.error(f"Error extracting data: {str(e)}")
            raise
    
    def transform(self, data: Dict[str, Any]) -> pd.DataFrame:
        """Transform raw data into staging format"""
        try:

            self.pg_logger.info(
                f"Starting Transform process for table {self.table_name}",
                extra={
                    'table_name': self.table_name,
                    'batch_id': getattr(self, 'batch_id', None)
                }
            )
            # Convert to DataFrame
            df = pd.DataFrame(data['data'])
            
            # Get column order from config
            staging_config = self.config_manager.get_table_config(self.table_name, 'staging_tables')
            if not staging_config or 'columns' not in staging_config:
                raise ValueError(f"No column configuration found for table: {self.table_name}")
            
            required_columns = staging_config['columns']
            
            # Add missing columns with null values
            for col in required_columns:
                if col not in df.columns:
                    if col == 'batch_id':
                        df[col] = self.batch_id
                    elif col == 'ingestion_timestamp':
                        df[col] = datetime.now()
                    else:
                        df[col] = None
            
            # Apply transformations from config
            if 'transformations' in staging_config:
                for transformation in staging_config['transformations']:
                    if transformation['type'] == 'replace_nat':
                        for col in transformation['columns']:
                            if col in df.columns:
                                df[col] = df[col].replace({pd.NaT: None})
                    elif transformation['type'] == 'replace_nan':
                        for col in transformation['columns']:
                            if col in df.columns:
                                df[col] = df[col].replace({np.nan: None})
            
            # Convert dob to date - ensure it's a Python date object
            if 'dob' in df.columns:
                df['dob'] = pd.to_datetime(df['dob'], errors='coerce')
            
            # Convert load_date to datetime
            if 'load_date' in df.columns:
                df['load_date'] = pd.to_datetime(df['load_date'], errors='coerce')
            
            # Convert gender to string and handle nulls
            if 'gender' in df.columns:
                df['gender'] = df['gender'].fillna('UNKNOWN').astype(str)
            
            # Convert annual_salary to float and handle nulls
            if 'annual_salary' in df.columns:
                df['annual_salary'] = pd.to_numeric(df['annual_salary'], errors='coerce')
            
            # Convert person_number to string
            if 'person_number' in df.columns:
                df['person_number'] = df['person_number'].astype(str)
            
            # Ensure columns are in the correct order
            df = df[required_columns]
            
            # Debug logging
            self.logger.info(f"DataFrame columns: {df.columns.tolist()}")
            self.logger.info(f"DataFrame dtypes:\n{df.dtypes}")
            self.logger.info(f"DataFrame head:\n{df.head()}")
            
            return df
            
        except Exception as e:
            self.logger.error(f"Error in transform: {str(e)}")
            raise
    
    def load(self, data: pd.DataFrame) -> bool:
        """
        Load transformed data into staging table
        """
        try:

            self.pg_logger.info(
                f"Starting Load process for table {self.table_name}",
                extra={
                    'table_name': self.table_name,
                    'batch_id': getattr(self, 'batch_id', None)
                }
            )
            # Robustly convert all pd.NA and np.nan to None for DB compatibility
            data = data.astype(object).where(pd.notnull(data), None)

            # Get schema and table name from staging_tables config
            table_config = self.config_manager.get_table_config(self.table_name, 'staging_tables')
            schema = table_config.get('schema')
            table_name = table_config.get('table')
            if not schema or not table_name:
                raise ValueError("No schema or table specified in staging_tables configuration")

            # Debug logging
            self.logger.info(f"Loading data to {schema}.{table_name}")
            self.logger.info(f"DataFrame columns: {data.columns.tolist()}")
            self.logger.info(f"DataFrame dtypes:\n{data.dtypes}")
            self.logger.info(f"DataFrame head:\n{data.head()}")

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
                    batch_size=50000  # Process in larger batches for better performance
                )
            else:
                # For incremental loading, use append mode
                self.postgres_client.load_dataframe(
                    df=data,
                    table_name=table_name,
                    schema=schema,
                    use_s3=False,  # Force direct database inserts
                    avoid_duplicates=True,  # Avoid duplicates in incremental mode
                    batch_size=50000  # Process in larger batches for better performance
                )

            self.logger.info(f"Successfully loaded {len(data)} records to {schema}.{table_name}")
            self.pg_logger.info(
                f"Successfully loaded {len(data)} records to {schema}.{table_name}",
                extra={
                    'table_name': self.table_name,
                    'batch_id': getattr(self, 'batch_id', None)
                }
            )
            return True
        except Exception as e:
            self.logger.error(f"Error loading data: {str(e)}")
            return False

    def validate(self, data: pd.DataFrame) -> bool:
        """Validate transformed data"""
        try:
            validation_passed = True
            validation_failures = []
            
            # Get table configuration
            table_config = self.config_manager.get_table_config(self.table_name, 'staging_tables')
            
            # Log all validation failures in a single batch if any exist
            if validation_failures and len(validation_failures) > 0:
                try:
                    failure_df = pd.DataFrame(validation_failures)
                    self.postgres_client.update_table(
                        df=failure_df,
                        table_name='issue_log',
                        schema='data_issues',
                        use_s3=False,  # Since this is a small batch, direct DB insert is fine
                        id_auto_generated=True,
                        primary_key_column='id'
                    )
                    self.logger.info(f"Logged {len(validation_failures)} validation failures")
                except Exception as e:
                    self.logger.error(f"Failed to log validation failures: {str(e)}")
            elif validation_failures:
                # Log that we found validation failures but they were empty
                self.logger.info("No validation failures to log (empty validation_failures list)")
            
            return validation_passed
            
        except Exception as e:
            self.logger.error(f"Error validating data: {str(e)}")
            return False

    def run(self) -> bool:
        """Run complete ETL process"""
        try:
            self.pg_logger.info(
                f"Starting RawToStagingETL process for table {self.table_name}",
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
"""
Base ETL class for extracting data from external sources and loading into raw database tables.
Handles common patterns for external data extraction (APIs, S3, files), cleaning, and raw database loading.
"""

import time
import random
import pandas as pd
from abc import ABC, abstractmethod
from typing import Any, Optional
from datetime import datetime
import logging
from .base_etl import BaseETL
from resource_handler.aws.postgres import PostgresClient
from data_utilities.src.configurations.config_manager import ConfigManager


class RawETL(BaseETL[Any, pd.DataFrame], ABC):
    """
    Base class for ETL processes that extract data from external sources into raw database tables.
    
    This class uses the Strategy Pattern to support multiple data source types (APIs, S3, Files).
    Child classes implement source-specific extraction logic while inheriting common loading,
    error handling, and retry mechanisms.
    """
    
    def __init__(
        self,
        config: PostgresClient,
        source_system: str,
        target_table: str,
        target_schema: str = 'raw'
    ):
        """
        Initialize RawETL instance.
        
        Args:
            config: PostgresClient instance for database operations
            source_system: Name of the source system (e.g., 'amplitude', 's3', 'file')
            target_table: Name of the target raw table
            target_schema: Schema name for raw tables (default: 'raw')
        """
        super().__init__(config)
        self.source_system = source_system
        self.target_table = target_table
        self.target_schema = target_schema
    
    @abstractmethod
    def extract(self) -> Any:
        """
        Extract data from external source.
        
        This method must be implemented by child classes to handle source-specific
        extraction logic (API calls, S3 downloads, file reads, etc.).
        
        Returns:
            Any: Extracted data in source-specific format
        """
        pass
    
    def transform(self, data: Any) -> pd.DataFrame:
        """
        Transform extracted data into DataFrame format for database insertion.
        
        For raw data ETL, transformation is typically minimal - just structuring
        data for database insertion. Child classes should override this method
        to implement source-specific transformation logic.
        
        Args:
            data: Extracted data from source
            
        Returns:
            pd.DataFrame: Transformed data ready for database insertion
        """
        # Default implementation - child classes should override
        if isinstance(data, pd.DataFrame):
            return data
        elif isinstance(data, list):
            return pd.DataFrame(data)
        else:
            raise ValueError(f"Unsupported data type for transformation: {type(data)}")
    
    def load(self, data: pd.DataFrame) -> bool:
        """
        Load transformed data into raw database table.
        
        Uses PostgresClient.load_dataframe with batch processing for efficient
        insertion of large datasets.
        
        Args:
            data: Transformed DataFrame to load
            
        Returns:
            bool: True if load successful, False otherwise
        """
        try:
            self.logger.info(f"Loading {len(data)} records to {self.target_schema}.{self.target_table}")
            
            # Ensure DataFrame only has the columns we want to insert
            # This is important for tables with generated columns
            insert_columns = data.columns.tolist()
            self.logger.info(f"Columns to insert: {insert_columns}")
            
            self.postgres_client.load_dataframe(
                df=data,
                table_name=self.target_table,
                schema=self.target_schema,
                use_s3=False,  # Direct insert for raw data
                avoid_duplicates=False,  # Duplicates handled downstream
                id_auto_generated=True,  # Primary key is auto-generated
                primary_key_column='id',
                batch_size=1000  # Process 1000 rows at a time
            )
            
            self.logger.info(f"Successfully loaded {len(data)} records to {self.target_schema}.{self.target_table}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error loading data to {self.target_schema}.{self.target_table}: {str(e)}")
            import traceback
            self.logger.error(traceback.format_exc())
            return False
    
    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate transformed data before loading.
        
        For raw data ETL, validation is minimal - typically just checking that
        data was extracted. Child classes can override for additional validation.
        
        Args:
            data: Transformed DataFrame to validate
            
        Returns:
            bool: True if validation passes, False otherwise
        """
        if data.empty:
            self.logger.error(f"Validation failed: No data extracted from {self.source_system}")
            
            # Log validation failure to data_issues.issue_log
            self.log_validation_failure(
                target_schema=self.target_schema,
                target_table=self.target_table,
                target_row_id=None,
                issue_type='No Data Extracted',
                target_column=None,
                target_column_value=None
            )
            
            return False
        
        self.logger.info(f"Validation passed: {len(data)} records extracted from {self.source_system}")
        return True
    
    def _retry_with_backoff(
        self,
        func,
        max_retries: int = 5,
        base_delay: float = 1.0,
        exponential: bool = True
    ):
        """
        Retry a function with exponential backoff for handling transient failures.
        
        Useful for external service calls (APIs, S3, etc.) that may fail due to
        rate limiting, network issues, or temporary service unavailability.
        
        Args:
            func: Function to retry
            max_retries: Maximum number of retry attempts
            base_delay: Base delay in seconds between retries
            exponential: Whether to use exponential backoff (default: True)
            
        Returns:
            Result of the function call
            
        Raises:
            Exception: If all retry attempts fail
        """
        for attempt in range(max_retries):
            try:
                return func()
            except Exception as e:
                if attempt == max_retries - 1:
                    self.logger.error(f"Failed after {max_retries} attempts: {str(e)}")
                    raise
                
                # Calculate delay with exponential backoff and jitter
                if exponential:
                    delay = base_delay * (2 ** attempt) + random.uniform(0, 1)
                else:
                    delay = base_delay + random.uniform(0, 1)
                
                self.logger.warning(
                    f"Attempt {attempt + 1}/{max_retries} failed: {str(e)}. "
                    f"Retrying in {delay:.1f}s..."
                )
                time.sleep(delay)
        
        raise Exception(f"Failed after {max_retries} attempts")
    
    def run(self) -> bool:
        """
        Run complete ETL process with validation.
        
        Overrides base class to include validation step between transform and load.
        
        Returns:
            bool: True if ETL process completed successfully, False otherwise
        """
        try:
            self.logger.info(f"Starting {self.source_system} -> {self.target_schema}.{self.target_table} ETL process")
            self.logger.info(f"Batch ID: {self.batch_id}")
            
            # Extract
            self.logger.info("Extracting data...")
            data = self.extract()
            
            # Transform
            self.logger.info("Transforming data...")
            transformed = self.transform(data)
            
            # Validate
            self.logger.info("Validating data...")
            validation_passed = self.validate(transformed)
            if not validation_passed:
                self.logger.warning("Validation failed - skipping load")
                return False
            
            # Load
            self.logger.info("Loading data...")
            success = self.load(transformed)
            
            if success:
                self.logger.info(f"ETL process completed successfully: {len(transformed)} records processed")
            else:
                self.logger.error("ETL process failed during loading")
            
            return success
            
        except Exception as e:
            self.logger.error(f"ETL process failed: {str(e)}")
            import traceback
            self.logger.error(traceback.format_exc())
            return False


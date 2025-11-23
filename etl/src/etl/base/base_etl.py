from abc import ABC, abstractmethod
from typing import Dict, Any, TypeVar, Generic, Optional
from datetime import datetime
import logging
from resource_handler.aws.postgres import PostgresClient
from data_utilities.src.configurations.config_manager import ConfigManager
from data_utilities.src.log_management.logging_setup import setup_logger
import pandas as pd

T = TypeVar('T')  # Input type
R = TypeVar('R')  # Output type

class BaseETL(ABC, Generic[T, R]):
    """Base class for all ETL processes"""
    def __init__(self, config: PostgresClient):
        self.postgres_client = config
        self.config_manager = ConfigManager()
        self.logger = self._setup_logger()
        self.batch_id = self._generate_batch_id()
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logger for the ETL process using data_utilities logging setup"""
        # Get logging config from config manager
        log_config = self.config_manager.get_logging_config()
        
        # Setup paths for human and structured logs
        human_log_file = log_config.get('file_path', 'logs/human.log')
        structured_log_file = log_config.get('structured_file_path', 'logs/structured.log')
        
        # Create logger using data_utilities setup
        logger = setup_logger(
            name=self.__class__.__name__,
            human_log_file=human_log_file,
            structured_log_file=structured_log_file
        )
        
        return logger
    
    def _generate_batch_id(self) -> str:
        """Generate a unique batch ID for the ETL process"""
        return f"{datetime.now().strftime('%Y%m%d%H%M%S')}_{self.__class__.__name__}"
    
    def _clean_string(self, value: Any) -> Optional[str]:
        """Clean string values"""
        if value is None:
            return None
        return str(value).strip()
    
    def _clean_numeric(self, value: Any) -> Optional[float]:
        """Clean numeric values"""
        if value is None:
            return None
        try:
            return float(value)
        except (ValueError, TypeError):
            return None
    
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
    
    def log_validation_failure(self, target_schema: str, target_table: str, target_row_id: Any, 
                             issue_type: str, target_column: str, target_column_value: Any) -> None:
        """
        Log a validation failure to the data_issues.issue_log table.
        
        Args:
            target_schema: Schema of the target table
            target_table: Name of the target table
            target_row_id: ID of the row that failed validation
            issue_type: Type of validation failure
            target_column: Column that failed validation
            target_column_value: Value that caused the validation failure
        """
        try:
            # Create a DataFrame with the validation failure data
            failure_data = pd.DataFrame([{
                'target_schema': target_schema,
                'target_table': target_table,
                'target_row_id': target_row_id,
                'issue_type': issue_type,
                'target_column': target_column,
                'target_column_value': target_column_value
            }])
            
            # Use update_table for efficient bulk insert
            self.postgres_client.update_table(
                df=failure_data,
                table_name='issue_log',
                schema='data_issues',
                use_s3=False  # Since this is a small insert, direct DB insert is fine
            )
            
            self.logger.info(f"Logged validation failure for {target_schema}.{target_table} row {target_row_id}")
        except Exception as e:
            self.logger.error(f"Failed to log validation failure: {str(e)}")
    
    @abstractmethod
    def extract(self) -> T:
        """Extract data from source"""
        pass
    
    @abstractmethod
    def transform(self, data: T) -> R:
        """Transform data"""
        pass
    
    @abstractmethod
    def load(self, data: R) -> bool:
        """Load data to target"""
        pass
    
    def run(self) -> bool:
        """Run complete ETL process"""
        try:
            self.logger.info(f"Starting ETL process with batch ID: {self.batch_id}")
            
            # Extract
            self.logger.info("Extracting data...")
            data = self.extract()
            
            # Transform
            self.logger.info("Transforming data...")
            transformed = self.transform(data)
            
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
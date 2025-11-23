from typing import Dict, Any, Optional
import pandas as pd
from datetime import datetime
from ..base.staging_to_analytics_etl import StagingToAnalyticsETL
import numpy as np
from resource_handler.aws.postgres import PostgresClient

# Constants
POSTGRES_INT_MIN = -2147483648
POSTGRES_INT_MAX = 2147483647
VALIDATION_BATCH_SIZE = 100000
MIN_DATE_ID = 19000101
MAX_DATE_ID = 21000101
MAX_TIME_ID = 235959


class AnalyticsEventsETL(StagingToAnalyticsETL):
    """
    ETL class for transforming staging events data into analytics format.
    
    This class handles the transformation of event data from staging tables
    into the analytics fact_events table, including dimension lookups,
    data type conversions, and comprehensive validation.
    """
    
    def __init__(self, config: PostgresClient):
        """
        Initialize the AnalyticsEventsETL.
        
        Args:
            config: PostgresClient instance for database operations
        """
        super().__init__(config, 'fact_events')

    def transform(self, data: pd.DataFrame) -> pd.DataFrame:
        """
        Transform the extracted events data for analytics loading.
        
        Performs structure transformation (column mapping) and value transformation
        (dimension lookups, data type conversions) in a single step.
        
        Args:
            data: DataFrame containing staging events data
            
        Returns:
            DataFrame with transformed analytics structure
            
        Raises:
            Exception: If transformation fails
        """
        try:
            analytics_df = pd.DataFrame()
            
            # Convert base integer columns
            analytics_df['event_id'] = pd.to_numeric(data['event_id'], errors='coerce').astype('Int64')
            analytics_df['person_number'] = pd.to_numeric(data['person_number'], errors='coerce').astype('Int64')
            analytics_df['order_number'] = pd.to_numeric(data['order_number'], errors='coerce').astype('Int64')

            # Perform dimension lookups
            analytics_df['product_id'] = self._lookup_product_id(data)
            analytics_df['event_type_id'] = self._lookup_event_type_id(data)
            analytics_df['domain_id'] = self._lookup_domain_id(data)
            analytics_df['source_id'] = self._lookup_source_id(data)

            # Convert datetime to date/time IDs
            event_datetime = pd.to_datetime(data['event_datetime'])
            analytics_df['event_date_id'] = (
                event_datetime.dt.strftime('%Y%m%d')
                .where(event_datetime.notna(), None)
                .astype('Int64')
            )
            analytics_df['event_time_id'] = (
                event_datetime.dt.strftime('%H%M%S')
                .where(event_datetime.notna(), None)
                .astype('Int64')
            )

            # Add metadata columns
            current_timestamp = datetime.now()
            analytics_df['batch_id'] = self.batch_id
            analytics_df['load_date_id'] = int(current_timestamp.strftime('%Y%m%d'))
            analytics_df['created_at'] = current_timestamp
            analytics_df['updated_at'] = current_timestamp

            # Validate and constrain integer columns to PostgreSQL limits
            self._constrain_integer_columns(analytics_df)

            # Reorder columns to match target schema
            column_order = [
                'event_id', 'person_number', 'product_id', 'event_type_id',
                'domain_id', 'source_id', 'event_date_id', 'event_time_id',
                'load_date_id', 'order_number', 'batch_id', 'created_at', 'updated_at'
            ]
            analytics_df = analytics_df[column_order]

            # Log integer column ranges for debugging
            self._log_integer_ranges(analytics_df)

            return analytics_df
        except Exception as e:
            self.logger.error(f"Error transforming events data: {str(e)}")
            raise

    def _lookup_product_id(self, data: pd.DataFrame) -> pd.Series:
        """Look up product_id from dim_products dimension table."""
        dim_products_config = self.config_manager.get_analytics_config('dim_products')
        product_schema = dim_products_config['schema']
        product_table = dim_products_config['table']
        product_query = f"SELECT product_id, product_name FROM {product_schema}.{product_table}"
        
        product_dim = self.postgres_client.query_database(product_query)
        product_map = dict(zip(product_dim['product_name'].str.lower(), product_dim['product_id']))
        
        # Normalize product names before mapping
        normalized_product = data['product'].replace(r'^\s*$', np.nan, regex=True).str.lower()
        normalized_product = normalized_product.replace('mes', 'momentum emergency savings')
        
        return normalized_product.map(product_map)

    def _lookup_event_type_id(self, data: pd.DataFrame) -> pd.Series:
        """Look up event_type_id from dim_event_type dimension table with normalization."""
        dim_event_type_config = self.config_manager.get_analytics_config('dim_event_type')
        event_type_schema = dim_event_type_config['schema']
        event_type_table = dim_event_type_config['table']
        event_type_query = f"SELECT event_type_id, event_type FROM {event_type_schema}.{event_type_table}"
        
        event_type_dim = self.postgres_client.query_database(event_type_query)
        
        def normalize_event_type(event_type: Any) -> Optional[str]:
            """Normalize event type values to handle underscores, hyphens, and other separators."""
            if pd.isna(event_type):
                return None
            normalized = str(event_type).lower().replace('_', ' ').replace('-', ' ')
            return ' '.join(normalized.split())
        
        # Apply normalization to both source data and dimension table
        normalized_source_event_types = data['event_type'].apply(normalize_event_type)
        normalized_dim_event_types = event_type_dim['event_type'].apply(normalize_event_type)
        
        # Create mapping with normalized values
        event_type_map = dict(zip(normalized_dim_event_types, event_type_dim['event_type_id']))
        
        # Log unmapped event types if any
        mapping_results = normalized_source_event_types.map(event_type_map)
        unmapped_count = mapping_results.isna().sum()
        if unmapped_count > 0:
            unmapped_types = data[mapping_results.isna()]['event_type'].unique()
            self.logger.warning(f"Found {unmapped_count} unmapped event types: {unmapped_types.tolist()}")
        
        return mapping_results

    def _lookup_domain_id(self, data: pd.DataFrame) -> pd.Series:
        """Look up domain_id from dim_domain dimension table."""
        dim_event_domain_config = self.config_manager.get_analytics_config('dim_domain')
        event_domain_schema = dim_event_domain_config['schema']
        event_domain_table = dim_event_domain_config['table']
        event_domain_query = f"SELECT domain_id, domain_name FROM {event_domain_schema}.{event_domain_table}"
        
        event_domain_dim = self.postgres_client.query_database(event_domain_query)
        event_domain_map = dict(zip(event_domain_dim['domain_name'].str.lower(), event_domain_dim['domain_id']))
        
        return data['event_domain'].str.lower().map(event_domain_map)

    def _lookup_source_id(self, data: pd.DataFrame) -> pd.Series:
        """Look up source_id from dim_event_source dimension table."""
        dim_event_source_config = self.config_manager.get_analytics_config('dim_event_source')
        event_source_schema = dim_event_source_config['schema']
        event_source_table = dim_event_source_config['table']
        event_source_query = f"SELECT source_id, source_name FROM {event_source_schema}.{event_source_table}"
        
        event_source_dim = self.postgres_client.query_database(event_source_query)
        event_source_map = dict(zip(event_source_dim['source_name'].str.lower(), event_source_dim['source_id']))
        
        return data['event_source'].str.lower().map(event_source_map)

    def _constrain_integer_columns(self, analytics_df: pd.DataFrame) -> None:
        """Ensure all integer columns are within PostgreSQL integer limits."""
        integer_columns = [
            'event_id', 'person_number', 'order_number', 'product_id',
            'event_type_id', 'domain_id', 'source_id', 'event_date_id',
            'event_time_id', 'load_date_id'
        ]
        
        for col in integer_columns:
            if col in analytics_df.columns:
                analytics_df[col] = pd.to_numeric(analytics_df[col], errors='coerce')
                analytics_df[col] = analytics_df[col].where(
                    (analytics_df[col] >= POSTGRES_INT_MIN) & (analytics_df[col] <= POSTGRES_INT_MAX),
                    None
                )
                analytics_df[col] = analytics_df[col].astype('Int64')

    def _log_integer_ranges(self, analytics_df: pd.DataFrame) -> None:
        """Log min/max values for integer columns for debugging purposes."""
        int_cols = analytics_df.select_dtypes(include=['int64', 'Int64']).columns
        if not int_cols.empty:
            ranges = analytics_df[int_cols].agg(['min', 'max'])
            self.logger.debug(f"Integer column ranges before load:\n{ranges}")

    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate transformed events data and log validation failures to the data_issues.issue_log table.
        
        Args:
            data: Transformed DataFrame
            
        Returns:
            bool: True if validation passes
        """
        try:
            validation_failures = []

            # Get table configuration
            table_config = self.config_manager.get_analytics_config(self.table_name)
            schema = table_config.get('schema', 'analytics')
            table = table_config.get('table', self.table_name)

            # Required fields validation
            required_fields = [
                'event_id', 'person_number', 'product_id', 'order_number',
                'event_type_id', 'domain_id', 'event_date_id', 'event_time_id',
                'load_date_id', 'source_id', 'batch_id', 'created_at', 'updated_at'
            ]
            for field in required_fields:
                if field not in data.columns:
                    self.logger.error(f"Missing required field: {field}")
                    validation_failures.append({
                        'target_schema': schema,
                        'target_table': table,
                        'target_row_id': None,
                        'issue_type': 'Missing Required Field',
                        'target_column': field,
                        'target_column_value': None,
                        'is_resolved': False,
                        'created_at': datetime.now()
                    })
                    # Don't set validation_passed = False - continue ETL process

            # Validate person numbers - for events, we'll be more lenient and only log issues without failing validation
            if hasattr(self, 'validate_person_numbers'):
                valid, person_failures = self.validate_person_numbers(data)
                if not valid and person_failures:
                    # For events, we'll log the person number issues but not fail validation
                    # This allows events to be loaded even if person numbers don't exist in staging persons
                    self.logger.warning(f"Found {len(person_failures)} events with invalid person numbers - these will be loaded but flagged as issues")
                    for row in person_failures:
                        validation_failures.append({
                            'target_schema': schema,
                            'target_table': table,
                            'target_row_id': row.get('event_id', None),
                            'issue_type': 'Invalid Person Number - Events Loaded Anyway',
                            'target_column': 'person_number',
                            'target_column_value': row.get('person_number', None),
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                    # Don't set validation_passed = False for events
            else:
                # fallback: just check for nulls - but be lenient for events
                if 'person_number' in data.columns and (data['person_number'].isna().any()):
                    null_person_count = data['person_number'].isna().sum()
                    self.logger.info(f"Found {null_person_count} events without person_number - this may be expected for system/anonymous events")
                    for idx, row in data[data['person_number'].isna()].iterrows():
                        validation_failures.append({
                            'target_schema': schema,
                            'target_table': table,
                            'target_row_id': row.get('event_id', None),
                            'issue_type': 'Event Missing Person Number (May be Expected)',
                            'target_column': 'person_number',
                            'target_column_value': None,
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                    # Don't set validation_passed = False for missing person numbers in events

            # Validate dimension keys - only product_id is optional for events
            # product_id can be null since not all events are linked to products
            required_dim_fields = ['event_type_id', 'domain_id', 'source_id']
            for dim_field in required_dim_fields:
                if dim_field in data.columns and data[dim_field].isna().any():
                    null_count = data[dim_field].isna().sum()
                    self.logger.info(f"Found {null_count} events without {dim_field} - logging as validation issues")
                    for idx, row in data[data[dim_field].isna()].iterrows():
                        validation_failures.append({
                            'target_schema': schema,
                            'target_table': table,
                            'target_row_id': row.get('event_id', None),
                            'issue_type': f'Null Value in Dimension Key',
                            'target_column': dim_field,
                            'target_column_value': None,
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                    # Don't set validation_passed = False - continue ETL process
            
            # For product_id, log nulls as informational issues but don't fail validation
            if 'product_id' in data.columns and data['product_id'].isna().any():
                null_product_count = data['product_id'].isna().sum()
                self.logger.info(f"Found {null_product_count} events without product_id - this is expected for events not linked to products")
                # Log these as informational issues without failing validation
                for idx, row in data[data['product_id'].isna()].iterrows():
                    validation_failures.append({
                        'target_schema': schema,
                        'target_table': table,
                        'target_row_id': row.get('event_id', None),
                        'issue_type': 'Event Not Linked to Product (Expected)',
                        'target_column': 'product_id',
                        'target_column_value': None,
                        'is_resolved': False,
                        'created_at': datetime.now()
                    })
                # Don't set validation_passed = False for product_id nulls

            # Validate date/time IDs
            for date_field in ['event_date_id', 'load_date_id']:
                if date_field in data.columns:
                    mask = ~data[date_field].between(MIN_DATE_ID, MAX_DATE_ID)
                    if mask.any():
                        invalid_count = mask.sum()
                        self.logger.info(f"Found {invalid_count} events with invalid {date_field} - logging as validation issues")
                        for idx, row in data[mask].iterrows():
                            validation_failures.append({
                                'target_schema': schema,
                                'target_table': table,
                                'target_row_id': row.get('event_id', None),
                                'issue_type': 'Invalid Date ID',
                                'target_column': date_field,
                                'target_column_value': row[date_field],
                                'is_resolved': False,
                                'created_at': datetime.now()
                            })

            if 'event_time_id' in data.columns:
                mask = ~data['event_time_id'].between(0, MAX_TIME_ID)
                if mask.any():
                    invalid_count = mask.sum()
                    self.logger.info(f"Found {invalid_count} events with invalid event_time_id - logging as validation issues")
                    for idx, row in data[mask].iterrows():
                        validation_failures.append({
                            'target_schema': schema,
                            'target_table': table,
                            'target_row_id': row.get('event_id', None),
                            'issue_type': 'Invalid Time ID',
                            'target_column': 'event_time_id',
                            'target_column_value': row['event_time_id'],
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                    # Don't set validation_passed = False - continue ETL process

            # Validate batch_id is not null
            if 'batch_id' in data.columns and data['batch_id'].isna().any():
                null_count = data['batch_id'].isna().sum()
                self.logger.info(f"Found {null_count} events without batch_id - logging as validation issues")
                for idx, row in data[data['batch_id'].isna()].iterrows():
                    validation_failures.append({
                        'target_schema': schema,
                        'target_table': table,
                        'target_row_id': row.get('event_id', None),
                        'issue_type': 'Null Value in batch_id',
                        'target_column': 'batch_id',
                        'target_column_value': None,
                        'is_resolved': False,
                        'created_at': datetime.now()
                    })
                # Don't set validation_passed = False - continue ETL process

            # Validate created_at and updated_at are not null
            for timestamp_field in ['created_at', 'updated_at']:
                if timestamp_field in data.columns and data[timestamp_field].isna().any():
                    null_count = data[timestamp_field].isna().sum()
                    self.logger.info(f"Found {null_count} events without {timestamp_field} - logging as validation issues")
                    for idx, row in data[data[timestamp_field].isna()].iterrows():
                        validation_failures.append({
                            'target_schema': schema,
                            'target_table': table,
                            'target_row_id': row.get('event_id', None),
                            'issue_type': f'Null Value in {timestamp_field}',
                            'target_column': timestamp_field,
                            'target_column_value': None,
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                    # Don't set validation_passed = False - continue ETL process

            # Log all validation failures in a single batch if any exist
            if validation_failures:
                try:
                    self.logger.info(f"Processing {len(validation_failures)} validation failures...")
                    
                    # Process in batches to avoid timeouts
                    total_failures = len(validation_failures)
                    
                    for i in range(0, total_failures, VALIDATION_BATCH_SIZE):
                        batch_end = min(i + VALIDATION_BATCH_SIZE, total_failures)
                        batch_failures = validation_failures[i:batch_end]
                        
                        batch_num = i // VALIDATION_BATCH_SIZE + 1
                        total_batches = (total_failures + VALIDATION_BATCH_SIZE - 1) // VALIDATION_BATCH_SIZE
                        self.logger.info(f"Processing batch {batch_num}/{total_batches} ({len(batch_failures)} failures)")
                        
                        failure_df = pd.DataFrame(batch_failures)
                        self.postgres_client.update_table(
                            df=failure_df,
                            table_name='issue_log',
                            schema='data_issues',
                            use_s3=False,  # Direct DB insert
                            id_auto_generated=True,
                            primary_key_column='id'
                        )
                        
                        self.logger.info(f"Successfully logged batch {batch_num}")
                    
                    self.logger.info(f"Completed logging {len(validation_failures)} validation failures to data_issues.issue_log")
                    
                except Exception as e:
                    self.logger.error(f"Failed to log validation failures: {str(e)}")
                    # Don't fail the entire validation process if logging fails
                    self.logger.warning("Continuing with ETL process despite validation logging failure")

            # Always return True to ensure ETL process continues regardless of validation issues
            # All validation failures are logged to data_issues.issue_log for monitoring
            return True
        except Exception as e:
            self.logger.error(f"Error validating events data: {str(e)}")
            return False
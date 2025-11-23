from typing import Dict, Any, Optional
from datetime import datetime
import pandas as pd
from ..base.raw_to_staging_etl import RawToStagingETL

class EventsETL(RawToStagingETL):
    """ETL class for processing events data"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config, 'stg_events')
    
    def transform(self, data: Dict[str, Any]) -> pd.DataFrame:
        """
        Transform raw events data into staging format.
        
        Args:
            data: Raw data dictionary containing 'data' and 'source_type'
            
        Returns:
            pd.DataFrame: Transformed data in staging format
        """
        # First get the base transformed data from parent class
        df = super().transform(data)
        
        # Then apply specific transformations for events
        if 'event_id' in df.columns:
            df['event_id'] = df['event_id'].astype('Int64')
        if 'event_type' in df.columns:
            df['event_type'] = df['event_type'].str.strip().str.lower()
        if 'event_domain' in df.columns:
            df['event_domain'] = df['event_domain'].str.strip().str.lower()
        if 'event_datetime' in df.columns:
            df['event_datetime'] = pd.to_datetime(df['event_datetime'])
        # Standardize event_source values
        event_source_mapping = {
            'Email link': 'email',
            'PRODUCT_SHOP': 'product shop',
            'R': 'rsa',
            'rsa': 'rsa',
            'RSA notification': 'rsa',
            'SMS link': 'sms',
            'Unknown': 'unknown',
            'Welcome pack': 'welcome pack',
            'WhatsApp': 'whatsapp'
        }
        if 'event_source' in df.columns:
            df['event_source'] = df['event_source'].map(event_source_mapping).fillna(df['event_source']).str.strip().str.lower()
        if 'person_number' in df.columns:
            df['person_number'] = df['person_number'].astype('Int64')
        if 'product' in df.columns:
            df['product'] = df['product'].str.strip().str.lower()
        # Safely convert order_number to nullable integer
        if 'order_number' in df.columns:
            df['order_number'] = pd.to_numeric(df['order_number'], errors='coerce').astype('Int64')
            self.logger.info(f"order_number dtype after conversion: {df['order_number'].dtype}")
        if 'load_date' in df.columns:
            df['load_date'] = pd.to_datetime(df['load_date'])
        # Add ingestion timestamp
        df['ingestion_timestamp'] = datetime.now()
        # Safely convert integer columns to Int64
        for col in ['event_id', 'person_number', 'order_number']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')
        # Replace all remaining NaN/NaT with None for DB compatibility
        df = df.where(pd.notnull(df), None)
        if 'load_date' in df.columns:
            df['load_date'] = pd.to_datetime(df['load_date'])
        return df
    
    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate transformed events data.
        
        Args:
            data: Transformed DataFrame
            
        Returns:
            bool: True if validation passes
        """
        try:
            validation_passed = True
            validation_failures = []
            
            # Get table configuration
            table_config = self.config_manager.get_table_config(self.table_name, 'staging_tables')
            
            # Required fields validation for events
            required_fields = [
                'event_id',
                'event_type',
                'event_domain',
                'event_datetime',
                'person_number',
                'load_date',
                'ingestion_timestamp',
                'batch_id'
            ]
            nullable_fields = ['order_number', 'product', 'event_source']
            for field in required_fields:
                if field not in data.columns:
                    self.logger.error(f"Missing required field: {field}")
                    validation_passed = False
                else:
                    # Only check for missing values if the field is not nullable
                    if field not in nullable_fields:
                        missing_mask = data[field].isna() | data[field].isnull()
                        if missing_mask.any():
                            # Collect rows with missing required field
                            missing_rows = data[missing_mask]
                            for _, row in missing_rows.iterrows():
                                validation_failures.append({
                                    'target_schema': table_config['schema'],
                                    'target_table': table_config['table'],
                                    'target_row_id': row.get('event_id', 12345),  # Use event_id as the row identifier
                                    'issue_type': 'Missing Required Field',
                                    'target_column': field,
                                    'target_column_value': None,
                                    'is_resolved': False,
                                    'created_at': datetime.now()
                                })
                            validation_passed = False
            
            # Person number validation if column exists
            if 'person_number' in data.columns:
                # Get valid person numbers
                valid_person_numbers = set(self.postgres_client.query_database(
                    "SELECT DISTINCT person_number FROM source.source_person"
                )['person_number'].tolist())
                
                # Check for both None/NaN and invalid values
                invalid_mask = data['person_number'].isna() | data['person_number'].isnull() | ~data['person_number'].isin(valid_person_numbers)
                if invalid_mask.any():
                    invalid_person_rows = data[invalid_mask]
                    for _, row in invalid_person_rows.iterrows():
                        validation_failures.append({
                            'target_schema': table_config['schema'],
                            'target_table': table_config['table'],
                            'target_row_id': row.get('event_id', 12345),
                            'issue_type': 'Invalid Person Number',
                            'target_column': 'person_number',
                            'target_column_value': row['person_number'],
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                    validation_passed = False
            
            # Log all validation failures in a single batch if any exist
            if validation_failures:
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
            
            return validation_passed
            
        except Exception as e:
            self.logger.error(f"Error validating data: {str(e)}")
            return False
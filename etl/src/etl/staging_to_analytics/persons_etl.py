from typing import Dict, Any
import pandas as pd
from datetime import datetime
from ..base.staging_to_analytics_etl import StagingToAnalyticsETL
import numpy as np

class AnalyticsPersonsETL(StagingToAnalyticsETL):
    """ETL class for transforming staging persons data into analytics dimension format"""
    
    def __init__(self, config):
        super().__init__(config, 'dim_persons')

    def transform(self, data: pd.DataFrame) -> pd.DataFrame:
        """
        Transform the extracted persons data for analytics dimension loading
        """
        try:
            if data.empty:
                self.logger.info("No data to transform")
                return pd.DataFrame()

            analytics_df = pd.DataFrame()
            
            # Map columns from staging to analytics
            analytics_df['person_number'] = data['person_number']
            analytics_df['gender'] = data['gender']
            analytics_df['dob'] = data['dob']
            analytics_df['annual_salary'] = data['annual_salary']
            analytics_df['batch_id'] = data['batch_id']
            
            # Convert load_date to load_date_id (integer format YYYYMMDD)
            if 'load_date' in data.columns:
                load_dates = pd.to_datetime(data['load_date'], errors='coerce')
                analytics_df['load_date_id'] = load_dates.dt.strftime('%Y%m%d')
                # Convert to integer, handling nulls
                analytics_df['load_date_id'] = pd.to_numeric(analytics_df['load_date_id'], errors='coerce')
            else:
                analytics_df['load_date_id'] = None
            
            # Add created_at timestamp
            current_timestamp = datetime.now()
            analytics_df['created_at'] = current_timestamp

            # Convert data types to ensure proper types for database insertion
            # Handle null values properly to maintain data types
            for col in analytics_df.columns:
                if col == 'person_number':
                    # Convert to integer
                    analytics_df[col] = pd.to_numeric(analytics_df[col], errors='coerce')
                elif col == 'gender':
                    # Ensure single character, handle nulls
                    analytics_df[col] = analytics_df[col].fillna('').astype(str).str[:1]  # Take first character only
                    analytics_df[col] = analytics_df[col].replace('', None)
                elif col == 'batch_id':
                    # Ensure string columns are strings, handle nulls
                    analytics_df[col] = analytics_df[col].fillna('').astype(str)
                    analytics_df[col] = analytics_df[col].replace('', None)
                elif col in ['dob']:
                    # Ensure date columns are dates
                    analytics_df[col] = pd.to_datetime(analytics_df[col], errors='coerce')
                elif col in ['annual_salary']:
                    # Convert numeric columns to float with proper precision
                    analytics_df[col] = pd.to_numeric(analytics_df[col], errors='coerce')
                elif col in ['load_date_id']:
                    # Ensure integer format for date_id
                    analytics_df[col] = pd.to_numeric(analytics_df[col], errors='coerce')
                elif col in ['created_at']:
                    # Ensure datetime columns are datetime
                    analytics_df[col] = pd.to_datetime(analytics_df[col], errors='coerce')

            # Final cleanup: Convert any NA types to None to prevent database adaptation errors
            analytics_df = analytics_df.replace([pd.NA, pd.NaT, np.nan], None)
            
            # Additional cleanup for any remaining problematic values
            for col in analytics_df.columns:
                col_dtype = str(analytics_df[col].dtype)
                if col_dtype == 'object':
                    # Handle any remaining numpy float64 NaN objects
                    analytics_df[col] = analytics_df[col].replace([np.nan, 'nan', 'NaN'], None)

            self.logger.info(f"Transformed {len(analytics_df)} records for dim_persons")
            return analytics_df

        except Exception as e:
            self.logger.error(f"Error transforming persons data: {str(e)}")
            raise

    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate transformed persons data and log validation failures to the data_issues.issue_log table.
        Args:
            data: Transformed DataFrame
        Returns:
            bool: True if validation passes
        """
        try:
            validation_passed = True
            validation_failures = []

            # Get table configuration
            table_config = self.config_manager.get_analytics_config(self.table_name)
            schema = table_config.get('schema', 'analytics')
            table = table_config.get('table', self.table_name)

            required_fields = ['person_number', 'gender', 'dob', 'annual_salary', 'load_date_id', 'batch_id', 'created_at']
            missing_fields = [field for field in required_fields if field not in data.columns]
            if missing_fields:
                self.logger.error(f"Missing required fields: {missing_fields}")
                for field in missing_fields:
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
                validation_passed = False

            # Check for all-null required fields
            all_null_fields = []
            for field in required_fields:
                if field in data.columns:
                    null_count = data[field].isnull().sum()
                    total_count = len(data[field])
                    if null_count == total_count:
                        all_null_fields.append(field)
                        validation_failures.append({
                            'target_schema': schema,
                            'target_table': table,
                            'target_row_id': None,
                            'issue_type': 'All Values Null',
                            'target_column': field,
                            'target_column_value': None,
                            'is_resolved': False,
                            'created_at': datetime.now()
                        })
                        validation_passed = False
            if all_null_fields:
                self.logger.error(f"All values null for required fields: {all_null_fields}")

            # Validate person numbers
            if 'person_number' in data.columns:
                person_numbers = data['person_number'].dropna()
                if len(person_numbers) > 0:
                    try:
                        min_person_number = person_numbers.min()
                        if min_person_number <= 0:
                            self.logger.error(f"Found invalid person_number values (min: {min_person_number})")
                            for idx, row in data[data['person_number'] <= 0].iterrows():
                                validation_failures.append({
                                    'target_schema': schema,
                                    'target_table': table,
                                    'target_row_id': idx,
                                    'issue_type': 'Invalid person_number',
                                    'target_column': 'person_number',
                                    'target_column_value': row['person_number'],
                                    'is_resolved': False,
                                    'created_at': datetime.now()
                                })
                            validation_passed = False
                    except Exception as e:
                        self.logger.warning(f"Could not validate person_number: {e}")

            # Validate gender values (should be single character)
            if 'gender' in data.columns:
                gender_values = data['gender'].dropna()
                if len(gender_values) > 0:
                    long_genders = gender_values[gender_values.str.len() > 1]
                    if len(long_genders) > 0:
                        self.logger.error(f"Found gender values longer than 1 character: {long_genders[:5]}")
                        for gender in long_genders.unique():
                            for idx, row in data[data['gender'] == gender].iterrows():
                                validation_failures.append({
                                    'target_schema': schema,
                                    'target_table': table,
                                    'target_row_id': idx,
                                    'issue_type': 'Gender Value Too Long',
                                    'target_column': 'gender',
                                    'target_column_value': gender,
                                    'is_resolved': False,
                                    'created_at': datetime.now()
                                })
                        validation_passed = False

            # Validate load_date_id format (should be YYYYMMDD)
            if 'load_date_id' in data.columns:
                date_ids = data['load_date_id'].dropna()
                if len(date_ids) > 0:
                    try:
                        # Check if values are in valid YYYYMMDD format
                        invalid_dates = []
                        for date_id in date_ids:
                            date_str = str(int(date_id))
                            if len(date_str) != 8 or not date_str.isdigit():
                                invalid_dates.append(date_id)
                            else:
                                # Check if it's a valid date
                                try:
                                    year = int(date_str[:4])
                                    month = int(date_str[4:6])
                                    day = int(date_str[6:8])
                                    if year < 1900 or year > 2100 or month < 1 or month > 12 or day < 1 or day > 31:
                                        invalid_dates.append(date_id)
                                except:
                                    invalid_dates.append(date_id)
                        if invalid_dates:
                            self.logger.error(f"Found invalid load_date_id values: {invalid_dates[:5]}")  # Show first 5
                            for date_id in invalid_dates:
                                for idx, row in data[data['load_date_id'] == date_id].iterrows():
                                    validation_failures.append({
                                        'target_schema': schema,
                                        'target_table': table,
                                        'target_row_id': idx,
                                        'issue_type': 'Invalid load_date_id',
                                        'target_column': 'load_date_id',
                                        'target_column_value': date_id,
                                        'is_resolved': False,
                                        'created_at': datetime.now()
                                    })
                            validation_passed = False
                    except Exception as e:
                        self.logger.warning(f"Could not validate load_date_id: {e}")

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
            self.logger.error(f"Error validating persons data: {str(e)}")
            return False

    def load(self, data: pd.DataFrame) -> bool:
        """
        Load transformed persons data into analytics table.
        Use parent class logic to respect incremental_load configuration.
        """
        try:
            self.logger.info(
                f"Starting Load process for table {self.table_name}",
                extra={
                    'table_name': self.table_name,
                    'batch_id': getattr(self, 'batch_id', None)
                }
            )
            
            # Convert np.nan to None before converting to object dtype
            data = data.replace([np.nan, 'np.float64', 'nan'], None)
            
            # Convert all types of NA values to None before converting to object dtype
            data = data.replace([np.nan, pd.NA, pd.NaT, 'np.float64', 'nan', '<NA>'], None)
            
            # Also handle any numpy float64 objects that might be present
            for col in data.columns:
                if data[col].dtype == 'object':
                    # Replace any string representations of np.nan
                    data[col] = data[col].replace(['<NA>', 'nan', 'NaN', 'NAN', 'np.float64', 'np.nan'], None)
            
            # Now convert to object dtype and handle any remaining null values
            data = data.astype(object).where(pd.notnull(data), None)

            # Final cleanup: Convert any remaining NA types to None
            data = data.replace([pd.NA, pd.NaT, np.nan], None)
            
            # Also handle any remaining NA objects
            for col in data.columns:
                data[col] = data[col].apply(lambda x: None if pd.isna(x) else x)

            # Use parent class load method to respect incremental_load configuration
            return super().load(data)
            
        except Exception as e:
            self.logger.error(f"Error loading data: {str(e)}")
            return False 
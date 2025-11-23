from typing import Dict, Any, Optional
from datetime import datetime
import pandas as pd
from ..base.raw_to_staging_etl import RawToStagingETL

class PersonsETL(RawToStagingETL):
    """ETL class for processing persons data"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config, 'stg_persons')
    
    def transform(self, data: Dict[str, Any]) -> pd.DataFrame:
        """
        Transform raw persons data into staging format.
        
        Args:
            data: Raw data dictionary containing 'data' and 'source_type'
            
        Returns:
            pd.DataFrame: Transformed data in staging format
        """
        # First get the base transformed data from parent class
        df = super().transform(data)
        
        # Then apply specific transformations for persons
        df['person_number'] = df['person_number'].astype('Int64')
        df['annual_salary'] = df['annual_salary'].astype('Float64')
        df['load_date'] = pd.to_datetime(df['load_date'])

        return df
    
    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate transformed persons data.
        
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
            
            # Required fields validation for persons
            required_fields = ['person_number', 'gender', 'dob', 'annual_salary', 'load_date']
            for field in required_fields:
                if field not in data.columns:
                    self.logger.error(f"Missing required field: {field}")
                    validation_passed = False
                else:
                    # Check for both None and NaN values
                    missing_mask = data[field].isna() | data[field].isnull()
                    if missing_mask.any():
                        # Collect rows with missing required field
                        missing_rows = data[missing_mask]
                        for _, row in missing_rows.iterrows():
                            validation_failures.append({
                                'target_schema': table_config['schema'],
                                'target_table': table_config['table'],
                                'target_row_id': row.get('person_number', 12345),  # Use person_number as the row identifier
                                'issue_type': 'Missing Required Field',
                                'target_column': field,
                                'target_column_value': None,
                                'is_resolved': False,
                                'created_at': datetime.now()
                            })
                        validation_passed = False
            
            # Gender validation
            valid_genders = {'M', 'F', 'O'}  # Male, Female, Other
            if not data['gender'].isin(valid_genders).all():
                invalid_rows = data[~data['gender'].isin(valid_genders)]
                for _, row in invalid_rows.iterrows():
                    validation_failures.append({
                        'target_schema': table_config['schema'],
                        'target_table': table_config['table'],
                        'target_row_id': row.get('person_number', 12345),
                        'issue_type': 'Invalid Gender',
                        'target_column': 'gender',
                        'target_column_value': row['gender'],
                        'is_resolved': False,
                        'created_at': datetime.now()
                    })
                validation_passed = False
            
            # DOB validation (must be in the past)
            if (data['dob'] > datetime.now().date()).any():
                invalid_rows = data[data['dob'] > datetime.now().date()]
                for _, row in invalid_rows.iterrows():
                    validation_failures.append({
                        'target_schema': table_config['schema'],
                        'target_table': table_config['table'],
                        'target_row_id': row.get('person_number', 12345),
                        'issue_type': 'Future Date of Birth',
                        'target_column': 'dob',
                        'target_column_value': row['dob'],
                        'is_resolved': False,
                        'created_at': datetime.now()
                    })
                validation_passed = False
            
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
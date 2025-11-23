# Validation Methods Refactoring Plan

## Problem Statement

Currently, validation methods are duplicated across multiple ETL base classes:

### Current Duplication

1. **`_validate_timestamp()`** - Appears in:
   - `base_etl.py` (line 58)
   - `raw_to_staging_etl.py` (line 87)
   - `staging_to_analytics_etl.py` (line 84)

2. **`validate_person_numbers()`** - Appears in:
   - `raw_to_staging_etl.py` (line 100) - Returns `bool`
   - `staging_to_analytics_etl.py` (line 97) - Returns `tuple[bool, List[Dict]]`

3. **`validate_group_codes()`** - Appears in:
   - `raw_to_staging_etl.py` (line 134) - Returns `bool`
   - `staging_to_analytics_etl.py` (line 159) - Returns `bool`

4. **`validate_and_standardize_gender()`** - Appears in:
   - `raw_to_staging_etl.py` (line 168) - Only in this class

### Issues with Current Approach

1. **Code Duplication**: Same logic repeated in multiple places
2. **Inconsistent Return Types**: `validate_person_numbers()` returns different types in different classes
3. **Maintenance Burden**: Bug fixes must be applied in multiple locations
4. **Testing Overhead**: Same tests need to be written multiple times
5. **Inconsistency Risk**: Methods can diverge over time

---

## Proposed Solution

Extract all validation methods to a centralized `data_utilities.validation` module with a consistent API.

---

## Proposed Structure

```
data_utilities/
└── src/
    └── validation/
        ├── __init__.py
        ├── referential.py      # Referential integrity validations
        ├── formats.py          # Format validations (timestamps, dates, etc.)
        ├── business_rules.py   # Business rule validations (gender, etc.)
        └── framework.py        # Validation framework/utilities
```

---

## Detailed Refactoring Plan

### 1. Create Validation Module Structure

#### `data_utilities/src/validation/__init__.py`

```python
"""
Data validation utilities for ETL processes.

This module provides reusable validation functions that can be used
across different ETL classes and standalone scripts.
"""

from .referential import (
    validate_person_numbers,
    validate_group_codes,
    validate_referential_integrity
)

from .formats import (
    validate_timestamp,
    validate_date,
    validate_numeric_range
)

from .business_rules import (
    validate_and_standardize_gender,
    validate_group_code_format
)

__all__ = [
    # Referential integrity
    'validate_person_numbers',
    'validate_group_codes',
    'validate_referential_integrity',
    # Format validations
    'validate_timestamp',
    'validate_date',
    'validate_numeric_range',
    # Business rules
    'validate_and_standardize_gender',
    'validate_group_code_format',
]
```

#### `data_utilities/src/validation/formats.py`

```python
"""
Format validation utilities for timestamps, dates, and other formatted data.
"""

from typing import Any, Optional
from datetime import datetime, date
import pandas as pd


def validate_timestamp(
    value: Any,
    format_string: Optional[str] = None,
    timezone: Optional[str] = None,
    allow_none: bool = True
) -> Optional[datetime]:
    """
    Validate and convert timestamp values.
    
    Args:
        value: Value to validate (str, datetime, pd.Timestamp, etc.)
        format_string: Optional format string for parsing strings
        timezone: Optional timezone to apply
        allow_none: Whether None values are allowed (default: True)
    
    Returns:
        Validated datetime object or None if invalid/allowed
    
    Examples:
        >>> validate_timestamp("2024-01-15T10:30:00")
        datetime(2024, 1, 15, 10, 30, 0)
        >>> validate_timestamp(None)
        None
        >>> validate_timestamp("invalid")
        None
    """
    if value is None:
        return None if allow_none else None
    
    # Already a datetime
    if isinstance(value, datetime):
        return value
    
    # Pandas Timestamp
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    
    # String parsing
    if isinstance(value, str):
        try:
            if format_string:
                return datetime.strptime(value, format_string)
            else:
                # Try ISO format first
                return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except (ValueError, TypeError):
            try:
                # Try pandas parsing as fallback
                return pd.to_datetime(value).to_pydatetime()
            except (ValueError, TypeError):
                return None
    
    return None


def validate_date(
    value: Any,
    format_string: Optional[str] = None,
    allow_none: bool = True
) -> Optional[date]:
    """
    Validate and convert date values (without time component).
    
    Args:
        value: Value to validate
        format_string: Optional format string for parsing
        allow_none: Whether None values are allowed
    
    Returns:
        Validated date object or None
    """
    timestamp = validate_timestamp(value, format_string, allow_none=allow_none)
    if timestamp:
        return timestamp.date()
    return None
```

#### `data_utilities/src/validation/referential.py`

```python
"""
Referential integrity validation utilities.

These functions validate that foreign key relationships are maintained
and that referenced entities exist in the database.
"""

from typing import List, Dict, Any, Optional, Tuple
import pandas as pd
from dataclasses import dataclass


@dataclass
class ValidationResult:
    """Result of a validation operation."""
    is_valid: bool
    failure_details: List[Dict[str, Any]]
    error_message: Optional[str] = None
    
    def __bool__(self):
        return self.is_valid


def validate_person_numbers(
    data: pd.DataFrame,
    person_number_column: str = 'person_number',
    postgres_client: Any = None,
    reference_table: str = 'source.source_person',
    reference_column: str = 'person_number',
    return_details: bool = False,
    logger: Any = None
) -> bool | Tuple[bool, List[Dict[str, Any]]]:
    """
    Validate person numbers in a DataFrame.
    
    This function checks:
    1. Person numbers are positive integers
    2. Person numbers exist in the reference table (referential integrity)
    
    Args:
        data: DataFrame containing person numbers to validate
        person_number_column: Name of the column containing person numbers
        postgres_client: PostgresClient instance for database queries
        reference_table: Reference table to check against (schema.table format)
        reference_column: Column name in reference table
        return_details: If True, returns tuple with failure details
        logger: Optional logger instance for error logging
    
    Returns:
        If return_details=False: bool indicating validity
        If return_details=True: tuple of (bool, List[Dict]) with failure details
    
    Examples:
        >>> result = validate_person_numbers(df, postgres_client=client)
        >>> if not result:
        ...     print("Validation failed")
        
        >>> is_valid, failures = validate_person_numbers(
        ...     df, 
        ...     postgres_client=client,
        ...     return_details=True
        ... )
    """
    failure_details = []
    
    if data is None or data.empty:
        if logger:
            logger.warning("Empty DataFrame provided for person number validation")
        if return_details:
            return True, []
        return True
    
    try:
        # Check for non-positive person numbers
        if (data[person_number_column] <= 0).any():
            invalid_rows = data[data[person_number_column] <= 0]
            for idx, row in invalid_rows.iterrows():
                failure_details.append({
                    'row_index': idx,
                    'person_number': row[person_number_column],
                    'issue_type': 'non_positive_person_number',
                    'error_message': f"Person number must be positive, got: {row[person_number_column]}"
                })
            
            error_msg = "Invalid person numbers found (must be positive)"
            if logger:
                logger.error(error_msg)
            
            if return_details:
                return False, failure_details
            return False
        
        # Validate referential integrity if postgres_client provided
        if postgres_client:
            try:
                # Query reference table
                query = f"SELECT DISTINCT {reference_column} FROM {reference_table}"
                valid_person_numbers_df = postgres_client.query_database(query)
                
                if valid_person_numbers_df is None or valid_person_numbers_df.empty:
                    error_msg = f"Failed to fetch valid person numbers from {reference_table}"
                    if logger:
                        logger.error(error_msg)
                    if return_details:
                        return False, failure_details
                    return False
                
                # Convert to set for fast lookup
                valid_person_numbers = set(
                    valid_person_numbers_df[reference_column].astype(int).tolist()
                )
                
                # Check data person numbers
                data_person_numbers = set(
                    data[person_number_column].astype(int).unique()
                )
                invalid_person_numbers = data_person_numbers - valid_person_numbers
                
                if invalid_person_numbers:
                    # Find rows with invalid person numbers
                    invalid_rows = data[
                        data[person_number_column].astype(int).isin(invalid_person_numbers)
                    ]
                    
                    for idx, row in invalid_rows.iterrows():
                        failure_details.append({
                            'row_index': idx,
                            'person_number': row[person_number_column],
                            'issue_type': 'referential_integrity_violation',
                            'error_message': f"Person number {row[person_number_column]} does not exist in {reference_table}",
                            'event_id': row.get('event_id', None)
                        })
                    
                    error_msg = f"Found {len(invalid_person_numbers)} person numbers that don't exist in {reference_table}"
                    if logger:
                        logger.error(error_msg)
                    
                    if return_details:
                        return False, failure_details
                    return False
                    
            except Exception as e:
                error_msg = f"Error querying reference table: {str(e)}"
                if logger:
                    logger.error(error_msg)
                if return_details:
                    return False, failure_details
                return False
        
        # All validations passed
        if return_details:
            return True, failure_details
        return True
        
    except Exception as e:
        error_msg = f"Failed to validate person numbers: {str(e)}"
        if logger:
            logger.error(error_msg)
        if return_details:
            return False, failure_details
        return False


def validate_group_codes(
    data: pd.DataFrame,
    group_code_column: str = 'group_code',
    postgres_client: Any = None,
    reference_table: str = 'source.source_groups',
    reference_column: str = 'group_code',
    expected_length: int = 3,
    case_sensitive: bool = False,
    logger: Any = None
) -> bool:
    """
    Validate group codes in a DataFrame.
    
    This function checks:
    1. Group codes match expected format (length)
    2. Group codes exist in the reference table (referential integrity)
    
    Args:
        data: DataFrame containing group codes to validate
        group_code_column: Name of the column containing group codes
        postgres_client: PostgresClient instance for database queries
        reference_table: Reference table to check against
        reference_column: Column name in reference table
        expected_length: Expected length of group codes (default: 3)
        case_sensitive: Whether comparison should be case-sensitive
        logger: Optional logger instance for error logging
    
    Returns:
        bool: True if all group codes are valid
    
    Examples:
        >>> is_valid = validate_group_codes(df, postgres_client=client)
        >>> if not is_valid:
        ...     print("Group code validation failed")
    """
    if data is None or data.empty:
        if logger:
            logger.warning("Empty DataFrame provided for group code validation")
        return True
    
    try:
        # Check for proper group code format (length)
        if not (data[group_code_column].str.len() == expected_length).all():
            error_msg = f"Invalid group code length (must be {expected_length} characters)"
            if logger:
                logger.error(error_msg)
            return False
        
        # Validate referential integrity if postgres_client provided
        if postgres_client:
            try:
                # Query reference table
                query = f"SELECT DISTINCT {reference_column} FROM {reference_table}"
                valid_group_codes_df = postgres_client.query_database(query)
                
                if valid_group_codes_df is None or valid_group_codes_df.empty:
                    error_msg = f"Failed to fetch valid group codes from {reference_table}"
                    if logger:
                        logger.error(error_msg)
                    return False
                
                # Normalize for comparison
                if case_sensitive:
                    valid_group_codes = set(
                        valid_group_codes_df[reference_column].tolist()
                    )
                    data_group_codes = set(data[group_code_column].unique())
                else:
                    valid_group_codes = set(
                        valid_group_codes_df[reference_column].str.upper().tolist()
                    )
                    data_group_codes = set(data[group_code_column].str.upper().unique())
                
                invalid_group_codes = data_group_codes - valid_group_codes
                
                if invalid_group_codes:
                    error_msg = f"Found {len(invalid_group_codes)} group codes that don't exist in {reference_table}: {list(invalid_group_codes)[:10]}"
                    if logger:
                        logger.error(error_msg)
                    return False
                    
            except Exception as e:
                error_msg = f"Error querying reference table: {str(e)}"
                if logger:
                    logger.error(error_msg)
                return False
        
        # All validations passed
        return True
        
    except Exception as e:
        error_msg = f"Failed to validate group codes: {str(e)}"
        if logger:
            logger.error(error_msg)
        return False
```

#### `data_utilities/src/validation/business_rules.py`

```python
"""
Business rule validation utilities.

These functions validate business-specific rules and standards.
"""

from typing import Optional
import pandas as pd


def validate_and_standardize_gender(
    data: pd.DataFrame,
    gender_column: str = 'gender',
    valid_genders: set = None,
    default_value: str = 'UNKNOWN',
    logger: Any = None
) -> bool:
    """
    Validate and standardize gender values in a DataFrame.
    
    This function:
    1. Converts gender values to uppercase
    2. Strips whitespace
    3. Replaces empty/None values with default
    4. Validates against allowed values
    
    Args:
        data: DataFrame containing gender values
        gender_column: Name of the column containing gender values
        valid_genders: Set of valid gender values (default: {'M', 'F', 'UNKNOWN'})
        default_value: Default value for empty/None (default: 'UNKNOWN')
        logger: Optional logger instance for error logging
    
    Returns:
        bool: True if all gender values are valid after standardization
    
    Note:
        This function modifies the DataFrame in-place by standardizing values.
    """
    if valid_genders is None:
        valid_genders = {'M', 'F', 'UNKNOWN'}
    
    if data is None or data.empty:
        if logger:
            logger.warning("Empty DataFrame provided for gender validation")
        return True
    
    try:
        # Convert to uppercase and strip whitespace
        data[gender_column] = data[gender_column].str.upper().str.strip()
        
        # Replace empty/None values with default
        data[gender_column] = data[gender_column].fillna(default_value)
        
        # Validate gender values
        invalid_genders = set(data[gender_column].unique()) - valid_genders
        
        if invalid_genders:
            error_msg = f"Found invalid gender values: {invalid_genders}"
            if logger:
                logger.error(error_msg)
            return False
        
        return True
        
    except Exception as e:
        error_msg = f"Failed to validate gender values: {str(e)}"
        if logger:
            logger.error(error_msg)
        return False
```

---

## 2. Update ETL Base Classes

### Updated `base_etl.py`

```python
from data_utilities.src.validation.formats import validate_timestamp as _validate_timestamp_util

class BaseETL(ABC, Generic[T, R]):
    """Base class for all ETL processes"""
    
    def _validate_timestamp(self, value: Any) -> Optional[datetime]:
        """
        Validate timestamp values (delegates to data_utilities).
        
        Note: This method is kept for backward compatibility.
        Consider using data_utilities.src.validation.formats.validate_timestamp directly.
        """
        return _validate_timestamp_util(value)
```

### Updated `raw_to_staging_etl.py`

```python
from data_utilities.src.validation.formats import validate_timestamp
from data_utilities.src.validation.referential import (
    validate_person_numbers,
    validate_group_codes
)
from data_utilities.src.validation.business_rules import (
    validate_and_standardize_gender
)

class RawToStagingETL(BaseETL[Dict[str, Any], pd.DataFrame], ABC):
    """ETL class for loading raw data into staging tables"""
    
    def _validate_timestamp(self, value: Any) -> Optional[datetime]:
        """Validate timestamp values (delegates to data_utilities)"""
        return validate_timestamp(value)
    
    def validate_person_numbers(
        self, 
        data: pd.DataFrame, 
        person_number_column: str = 'person_number'
    ) -> bool:
        """
        Validate person numbers (delegates to data_utilities).
        
        Note: This method is kept for backward compatibility.
        """
        return validate_person_numbers(
            data=data,
            person_number_column=person_number_column,
            postgres_client=self.postgres_client,
            reference_table='source.source_person',
            logger=self.logger
        )
    
    def validate_group_codes(
        self, 
        data: pd.DataFrame, 
        group_code_column: str = 'group_code'
    ) -> bool:
        """
        Validate group codes (delegates to data_utilities).
        
        Note: This method is kept for backward compatibility.
        """
        return validate_group_codes(
            data=data,
            group_code_column=group_code_column,
            postgres_client=self.postgres_client,
            reference_table='source.source_groups',
            logger=self.logger
        )
    
    def validate_and_standardize_gender(
        self, 
        data: pd.DataFrame, 
        gender_column: str = 'gender'
    ) -> bool:
        """
        Validate and standardize gender values (delegates to data_utilities).
        
        Note: This method is kept for backward compatibility.
        """
        return validate_and_standardize_gender(
            data=data,
            gender_column=gender_column,
            logger=self.logger
        )
```

### Updated `staging_to_analytics_etl.py`

```python
from data_utilities.src.validation.formats import validate_timestamp
from data_utilities.src.validation.referential import (
    validate_person_numbers,
    validate_group_codes
)

class StagingToAnalyticsETL(BaseETL[pd.DataFrame, pd.DataFrame], ABC):
    """ETL class for transforming staging data into analytics tables"""
    
    def _validate_timestamp(self, value: Any) -> Optional[datetime]:
        """Validate timestamp values (delegates to data_utilities)"""
        return validate_timestamp(value)
    
    def validate_person_numbers(
        self, 
        data: pd.DataFrame, 
        person_number_column: str = 'person_number'
    ) -> tuple[bool, List[Dict[str, Any]]]:
        """
        Validate person numbers (delegates to data_utilities).
        
        Returns tuple with failure details for better error reporting.
        """
        return validate_person_numbers(
            data=data,
            person_number_column=person_number_column,
            postgres_client=self.postgres_client,
            reference_table='staging.stg_persons',  # Different reference table
            return_details=True,  # Return details for analytics layer
            logger=self.logger
        )
    
    def validate_group_codes(
        self, 
        data: pd.DataFrame, 
        group_code_column: str = 'group_code'
    ) -> bool:
        """
        Validate group codes (delegates to data_utilities).
        """
        return validate_group_codes(
            data=data,
            group_code_column=group_code_column,
            postgres_client=self.postgres_client,
            reference_table='staging.stg_groups',  # Different reference table
            logger=self.logger
        )
```

---

## 3. Migration Strategy

### Phase 1: Create Validation Module (No Breaking Changes)
1. Create `data_utilities/src/validation/` module structure
2. Implement all validation functions
3. Write comprehensive unit tests
4. Document API and usage

### Phase 2: Add Wrapper Methods (Backward Compatible)
1. Update ETL base classes to import from `data_utilities`
2. Add wrapper methods that delegate to utilities
3. Keep existing method signatures for compatibility
4. Test that existing code still works

### Phase 3: Update Child Classes (Gradual Migration)
1. Update child ETL classes to use new utilities directly (optional)
2. Or continue using wrapper methods
3. Both approaches work during transition

### Phase 4: Deprecate Wrappers (Future)
1. Mark wrapper methods as deprecated
2. Update all references to use utilities directly
3. Remove wrapper methods in next major version

---

## 4. Benefits of This Approach

### Immediate Benefits
1. **Single Source of Truth**: Validation logic in one place
2. **Consistent API**: Same function signature across all uses
3. **Better Testing**: Test utilities independently
4. **Reusability**: Can be used in scripts, notebooks, other projects

### Long-term Benefits
1. **Easier Maintenance**: Fix bugs once, not in multiple places
2. **Better Documentation**: Centralized docs for validation functions
3. **Extensibility**: Easy to add new validation functions
4. **Performance**: Can optimize utilities independently

### Developer Experience
1. **IDE Support**: Better autocomplete and type hints
2. **Clearer Code**: Intent is clearer when using utility functions
3. **Flexibility**: Can choose return format (bool vs tuple) based on needs

---

## 5. Example Usage After Refactoring

### In ETL Classes (Current Pattern - Still Works)
```python
class EventsETL(RawToStagingETL):
    def validate(self, data: pd.DataFrame) -> bool:
        # Still works - uses wrapper method
        if not self.validate_person_numbers(data):
            return False
        return True
```

### Direct Usage (New Pattern - More Flexible)
```python
from data_utilities.src.validation.referential import validate_person_numbers

# In a standalone script
result = validate_person_numbers(
    df,
    postgres_client=client,
    return_details=True  # Get detailed failure info
)

is_valid, failures = result
if not is_valid:
    print(f"Found {len(failures)} validation failures")
    for failure in failures:
        print(f"  Row {failure['row_index']}: {failure['error_message']}")
```

### In Notebooks
```python
import pandas as pd
from data_utilities.src.validation import (
    validate_person_numbers,
    validate_group_codes,
    validate_and_standardize_gender
)

# Clean and validate data interactively
df_cleaned = df.copy()
validate_and_standardize_gender(df_cleaned)
is_valid = validate_person_numbers(df_cleaned, postgres_client=client)
```

---

## 6. Testing Strategy

### Unit Tests for Utilities
```python
# tests/test_validation_referential.py
def test_validate_person_numbers_positive():
    df = pd.DataFrame({'person_number': [1, 2, 3]})
    result = validate_person_numbers(df, postgres_client=None)
    assert result is True

def test_validate_person_numbers_negative():
    df = pd.DataFrame({'person_number': [-1, 0, 1]})
    result = validate_person_numbers(df, postgres_client=None)
    assert result is False

def test_validate_person_numbers_with_details():
    df = pd.DataFrame({'person_number': [-1, 1]})
    is_valid, failures = validate_person_numbers(
        df, 
        postgres_client=None,
        return_details=True
    )
    assert is_valid is False
    assert len(failures) == 1
    assert failures[0]['issue_type'] == 'non_positive_person_number'
```

### Integration Tests
```python
# tests/test_validation_integration.py
def test_validate_person_numbers_with_database():
    # Test with actual database connection
    result = validate_person_numbers(
        df,
        postgres_client=test_client,
        reference_table='source.source_person'
    )
    assert isinstance(result, bool)
```

---

## 7. Configuration Support (Future Enhancement)

Validation rules could be made configurable:

```yaml
# config/validation_rules.yaml
validation:
  person_numbers:
    reference_table: "source.source_person"
    reference_column: "person_number"
    min_value: 1
    max_value: 999999999
  
  group_codes:
    reference_table: "source.source_groups"
    reference_column: "group_code"
    expected_length: 3
    case_sensitive: false
  
  gender:
    valid_values: ["M", "F", "UNKNOWN"]
    default_value: "UNKNOWN"
```

---

## Summary

This refactoring plan:
1. ✅ Eliminates code duplication
2. ✅ Provides consistent API
3. ✅ Maintains backward compatibility
4. ✅ Enables better testing
5. ✅ Improves reusability
6. ✅ Sets foundation for future enhancements

The migration can be done incrementally without breaking existing code, making it a low-risk, high-value improvement.


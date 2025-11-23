from datetime import datetime, date
from typing import Union, Optional
import pandas as pd
from dateutil import parser

def standardize_date(date_value: Union[str, datetime, date, None]) -> Optional[datetime]:
    """Convert various date formats to a standardized datetime object."""
    if date_value is None:
        return None
    
    try:
        if isinstance(date_value, (datetime, date)):
            return datetime.combine(date_value, datetime.min.time()) if isinstance(date_value, date) else date_value
        
        if isinstance(date_value, str):
            # Try parsing with dateutil first
            try:
                return parser.parse(date_value)
            except:
                # Try common formats
                for fmt in ['%Y-%m-%d', '%m/%d/%Y', '%d/%m/%Y', '%Y/%m/%d']:
                    try:
                        return datetime.strptime(date_value, fmt)
                    except ValueError:
                        continue
                return None
        
        return None
    except Exception:
        return None

def format_date(date_value: Union[str, datetime, date], format_str: str = '%Y-%m-%d') -> str:
    """Format a date value to a string using the specified format."""
    standardized = standardize_date(date_value)
    if standardized is None:
        return ""
    return standardized.strftime(format_str)

def is_valid_date(date_value: Union[str, datetime, date]) -> bool:
    """Check if a date value is valid and can be parsed."""
    return standardize_date(date_value) is not None

def get_date_range(start_date: Union[str, datetime, date],
                  end_date: Union[str, datetime, date]) -> pd.DatetimeIndex:
    """Generate a range of dates between start_date and end_date."""
    start = standardize_date(start_date)
    end = standardize_date(end_date)
    
    if start is None or end is None:
        raise ValueError("Invalid date range")
    
    return pd.date_range(start=start, end=end)

def get_date_difference(date1: Union[str, datetime, date],
                       date2: Union[str, datetime, date],
                       unit: str = 'days') -> int:
    """Calculate the difference between two dates in the specified unit."""
    d1 = standardize_date(date1)
    d2 = standardize_date(date2)
    
    if d1 is None or d2 is None:
        raise ValueError("Invalid date values")
    
    delta = abs(d2 - d1)
    
    if unit == 'days':
        return delta.days
    elif unit == 'hours':
        return delta.total_seconds() / 3600
    elif unit == 'minutes':
        return delta.total_seconds() / 60
    elif unit == 'seconds':
        return delta.total_seconds()
    else:
        raise ValueError(f"Unsupported unit: {unit}")

def get_age(birth_date: Union[str, datetime, date],
           reference_date: Optional[Union[str, datetime, date]] = None) -> int:
    """Calculate age based on birth date and optional reference date."""
    birth = standardize_date(birth_date)
    if birth is None:
        raise ValueError("Invalid birth date")
    
    ref = standardize_date(reference_date) if reference_date else datetime.now()
    if ref is None:
        raise ValueError("Invalid reference date")
    
    age = ref.year - birth.year
    if (ref.month, ref.day) < (birth.month, birth.day):
        age -= 1
    return age 
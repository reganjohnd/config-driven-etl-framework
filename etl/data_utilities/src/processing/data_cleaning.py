import pandas as pd
import numpy as np
from typing import Union, List, Optional, Dict, Any
from .string_cleaners import clean_string
from .date_utils import standardize_date

class DataCleaner:
    """Class for cleaning and standardizing data."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """Initialize the data cleaner with optional configuration."""
        self.config = config or {}
    
    def clean_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean an entire dataframe using appropriate methods for each column."""
        df_clean = df.copy()
        
        for column in df_clean.columns:
            if pd.api.types.is_string_dtype(df_clean[column]):
                df_clean[column] = df_clean[column].apply(clean_string)
            elif pd.api.types.is_datetime64_any_dtype(df_clean[column]):
                df_clean[column] = df_clean[column].apply(standardize_date)
            elif pd.api.types.is_numeric_dtype(df_clean[column]):
                df_clean[column] = self._clean_numeric_column(df_clean[column])
        
        return df_clean
    
    def _clean_numeric_column(self, series: pd.Series) -> pd.Series:
        """Clean numeric columns by handling outliers and missing values."""
        # Handle missing values
        series = series.replace([np.inf, -np.inf], np.nan)
        
        # Remove outliers if configured
        if self.config.get('remove_outliers', False):
            q1 = series.quantile(0.25)
            q3 = series.quantile(0.75)
            iqr = q3 - q1
            lower_bound = q1 - 1.5 * iqr
            upper_bound = q3 + 1.5 * iqr
            series = series.clip(lower_bound, upper_bound)
        
        return series
    
    def standardize_column_names(self, df: pd.DataFrame) -> pd.DataFrame:
        """Standardize column names to lowercase with underscores."""
        df.columns = [col.lower().replace(' ', '_') for col in df.columns]
        return df
    
    def remove_duplicates(self, df: pd.DataFrame, subset: Optional[List[str]] = None) -> pd.DataFrame:
        """Remove duplicate rows from the dataframe."""
        return df.drop_duplicates(subset=subset, keep='first')
    
    def fill_missing_values(self, df: pd.DataFrame, strategy: str = 'mean') -> pd.DataFrame:
        """Fill missing values using the specified strategy."""
        df_clean = df.copy()
        
        for column in df_clean.columns:
            if df_clean[column].isnull().any():
                if pd.api.types.is_numeric_dtype(df_clean[column]):
                    if strategy == 'mean':
                        df_clean[column] = df_clean[column].fillna(df_clean[column].mean())
                    elif strategy == 'median':
                        df_clean[column] = df_clean[column].fillna(df_clean[column].median())
                elif pd.api.types.is_string_dtype(df_clean[column]):
                    df_clean[column] = df_clean[column].fillna('')
        
        return df_clean 
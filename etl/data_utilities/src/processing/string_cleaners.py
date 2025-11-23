import re
import unicodedata
from typing import Optional, Union

def clean_string(text: Union[str, None]) -> str:
    """Clean and standardize a string value."""
    if text is None:
        return ""
    
    # Convert to string if not already
    text = str(text)
    
    # Remove extra whitespace
    text = ' '.join(text.split())
    
    # Convert to lowercase
    text = text.lower()
    
    # Remove special characters but keep alphanumeric and basic punctuation
    text = re.sub(r'[^a-z0-9\s.,!?-]', '', text)
    
    return text.strip()

def normalize_unicode(text: str) -> str:
    """Normalize unicode characters to their closest ASCII representation."""
    return unicodedata.normalize('NFKD', text).encode('ASCII', 'ignore').decode('ASCII')

def remove_special_chars(text: str, keep_chars: Optional[str] = None) -> str:
    """Remove special characters from string, optionally keeping specified characters."""
    if keep_chars is None:
        keep_chars = ''
    pattern = f'[^a-zA-Z0-9{re.escape(keep_chars)}]'
    return re.sub(pattern, '', text)

def standardize_whitespace(text: str) -> str:
    """Standardize whitespace in string (convert all whitespace to single spaces)."""
    return ' '.join(text.split())

def truncate_string(text: str, max_length: int, suffix: str = '...') -> str:
    """Truncate string to maximum length with optional suffix."""
    if len(text) <= max_length:
        return text
    return text[:max_length - len(suffix)] + suffix

def clean_phone_number(phone: str) -> str:
    """Clean and standardize phone number format."""
    # Remove all non-numeric characters
    digits = re.sub(r'\D', '', phone)
    
    # Format as (XXX) XXX-XXXX if 10 digits
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
    return digits

def clean_email(email: str) -> str:
    """Clean and standardize email address."""
    if not email:
        return ""
    
    # Convert to lowercase and remove whitespace
    email = email.lower().strip()
    
    # Basic email validation
    if not re.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', email):
        return ""
    
    return email 
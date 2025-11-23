# PLANNING.md - Amplitude Raw ETL Implementation

## Overview
This document outlines the implementation plan for the Amplitude Raw ETL feature, which extracts event data from the Amplitude Export API and loads it into PostgreSQL raw tables.

## Implementation Scope

### In Scope
- Create abstract `RawETL` base class for external data extraction
- Implement `AmplitudeETL` class for Amplitude-specific data extraction
- Extract raw event data from Amplitude Export API (NDJSON format)
- Load JSON data into `raw.amplitude_raw_events` table
- Integration with `run_etl.py` orchestration
- Error handling and logging
- Configuration management

### Out of Scope
- Staging table processing (handled by SQL functions)
- Dimension table processing (handled by SQL functions)
- Data validation beyond checking for empty results
- Deduplication (handled downstream)

## Architecture Design

### Class Hierarchy
```
BaseETL (Abstract Base)
├── RawETL (External sources → Raw tables) [NEW]
│   └── AmplitudeETL (Amplitude API → Raw table) [NEW]
└── RawToStagingETL (Raw tables → Staging tables) [EXISTING]
    └── EventsETL, CGInstructionETL, etc. [EXISTING]
```

### Design Pattern: Strategy Pattern for Data Sources
The `RawETL` base class will use the **Strategy Pattern** to support multiple data source types:

```python
class RawETL(BaseETL):
    """
    Abstract base class for extracting data from external sources.
    Uses Strategy Pattern to support multiple source types (API, S3, Files).
    """
    
    @abstractmethod
    def extract(self) -> Any:
        """Extract data from external source - implementation varies by source type"""
        pass
    
    @abstractmethod
    def _get_source_data(self) -> Any:
        """Strategy method - implemented differently for API, S3, File sources"""
        pass
```

**Rationale**: This design allows future implementations (S3ETL, FileETL, etc.) to inherit from RawETL and implement their own extraction strategies while sharing common loading and error handling logic.

## File Structure

### New Files to Create
```
src/etl/base/raw_etl.py          # Abstract base class for raw data extraction
src/etl/raw/                     # New directory for raw ETL implementations
src/etl/raw/__init__.py          # Package initialization
src/etl/raw/amplitude_etl.py     # Amplitude-specific ETL implementation
```

### Files to Modify
```
src/etl/__init__.py              # Add raw ETL imports
src/main/run_etl.py              # Integrate AmplitudeETL into orchestration
config/etl_config.yaml           # Add Amplitude configuration
```

## Implementation Details

### 1. RawETL Base Class (`src/etl/base/raw_etl.py`)

**Purpose**: Abstract base class for extracting data from external sources into raw database tables.

**Key Features**:
- Inherits from `BaseETL[Any, pd.DataFrame]`
- Provides common retry logic with exponential backoff
- Handles database connection management
- Implements standard load pattern for JSONB columns
- Abstract methods for source-specific extraction

**Code Structure**:
```python
class RawETL(BaseETL[Any, pd.DataFrame], ABC):
    def __init__(
        self,
        config: PostgresClient,
        source_system: str,
        target_table: str,
        target_schema: str = 'raw'
    ):
        super().__init__(config)
        self.source_system = source_system
        self.target_table = target_table
        self.target_schema = target_schema
    
    @abstractmethod
    def extract(self) -> Any:
        """Extract data from external source"""
        pass
    
    def transform(self, data: Any) -> pd.DataFrame:
        """
        Transform extracted data into DataFrame with JSONB column.
        For raw data, transformation is minimal - just structure for database insertion.
        """
        pass
    
    def load(self, data: pd.DataFrame) -> bool:
        """Load data into raw table using batch insertion"""
        pass
    
    def validate(self, data: pd.DataFrame) -> bool:
        """Validate that data was extracted (non-empty check)"""
        pass
    
    def _retry_with_backoff(self, func, max_retries: int = 5, base_delay: float = 1.0):
        """Retry logic with exponential backoff for external service calls"""
        pass
```

### 2. AmplitudeETL Class (`src/etl/raw/amplitude_etl.py`)

**Purpose**: Extract raw event data from Amplitude Export API and load into PostgreSQL.

**Key Features**:
- Uses AmplitudeClient from resource_handler package
- Processes NDJSON response format
- Handles date range parameters for yesterday's events
- Batch processing for large volumes
- Minimal transformation (raw JSON storage)

**Code Structure**:
```python
class AmplitudeETL(RawETL):
    def __init__(self, config: PostgresClient):
        super().__init__(
            config=config,
            source_system='amplitude',
            target_table='amplitude_raw_events',
            target_schema='raw'
        )
        self._init_amplitude_client()
    
    def _init_amplitude_client(self):
        """Initialize Amplitude client from configuration"""
        amp_config = self.config_manager.get_amplitude_config()
        self.amplitude_client = AmplitudeClient(
            api_key=amp_config['api_key'],
            secret_key=amp_config['secret_key'],
            environment=amp_config.get('environment', 'local'),
            deployment=amp_config.get('deployment', 'dev')
        )
    
    def _get_date_range(self) -> Tuple[str, str]:
        """Get date range for yesterday's events"""
        yesterday = datetime.now() - timedelta(days=1)
        start = yesterday.replace(hour=0, minute=0, second=0)
        end = yesterday.replace(hour=23, minute=59, second=59)
        return (
            start.strftime('%Y%m%dT%H'),
            end.strftime('%Y%m%dT%H')
        )
    
    def extract(self) -> List[Dict[str, Any]]:
        """
        Extract raw event data from Amplitude Export API.
        Returns list of event dictionaries from NDJSON response.
        """
        start_date, end_date = self._get_date_range()
        
        def fetch_data():
            # Call Export API and get NDJSON response
            response = self.amplitude_client.export_events(
                start=start_date,
                end=end_date
            )
            # Parse NDJSON: one JSON object per line
            events = []
            for line in response.split('\n'):
                if line.strip():
                    events.append(json.loads(line))
            return events
        
        return self._retry_with_backoff(fetch_data)
    
    def transform(self, data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Minimal transformation: convert to DataFrame with raw JSONB column.
        Uses psycopg2.extras.Json adapter for proper JSONB handling.
        Each row has ingestion_timestamp and raw JSON data.
        """
        from psycopg2.extras import Json
        
        df = pd.DataFrame({
            'ingestion_timestamp': [datetime.now()] * len(data),
            'raw': [Json(event) for event in data]  # Json adapter handles JSONB casting
        })
        return df
    
    def validate(self, data: pd.DataFrame) -> bool:
        """
        Validate that data was extracted.
        Logs data issue if no data found.
        """
        if data.empty:
            self.logger.error("No data extracted from Amplitude Export API")
            # Log to data_issues.issue_log
            return False
        return True
    
    def load(self, data: pd.DataFrame) -> bool:
        """
        Load data into raw.amplitude_raw_events table using batch insertion.
        Uses PostgresClient.load_dataframe with direct insert.
        """
        pass
```

### 3. Batch Processing Strategy

**Question 10 Analysis**: Based on the PostgresClient code review:

**Recommendation: Use Existing Batch Logic with JSONB Adapter**

The existing `PostgresClient.load_dataframe()` method supports batch processing through the `batch_size` parameter. However, for JSONB columns, we need to use `psycopg2.extras.Json` adapter to ensure proper type casting.

**Implementation Approach**:
```python
from psycopg2.extras import Json

def load(self, data: pd.DataFrame) -> bool:
    """Load using existing PostgresClient batch processing"""
    self.postgres_client.load_dataframe(
        df=data,
        table_name=self.target_table,
        schema=self.target_schema,
        use_s3=False,  # Direct insert for raw data
        avoid_duplicates=False,  # Duplicates handled downstream
        id_auto_generated=True,  # id column is auto-generated
        primary_key_column='id',
        batch_size=1000  # Process 1000 rows at a time
    )
    return True
```

**JSONB Handling**:
The transform method wraps each JSON object in `psycopg2.extras.Json()`:
```python
df = pd.DataFrame({
    'raw': [Json(event) for event in data]  # Json adapter handles JSONB casting
})
```

**How It Works**:
- `psycopg2.extras.Json` automatically handles JSONB type casting during insertion
- The existing `execute_values()` in `_load_direct()` recognizes Json objects
- No modifications needed to PostgresClient code
- Proven approach for JSONB data with psycopg2

**Rationale**:
- ✅ No changes required to resource_handler PostgresClient
- ✅ Existing `_load_direct()` method handles batching via `execute_values()`
- ✅ `psycopg2.extras.Json` provides automatic JSONB type casting
- ✅ Proven batch insertion pattern already in place
- ✅ Handles retries and error recovery
- ✅ Works seamlessly with JSONB columns

### 4. Configuration Changes (`config/etl_config.yaml`)

**Add Amplitude Configuration Section**:
```yaml
# Amplitude API Configuration
amplitude:
  api_key: ${AMPLITUDE_API_KEY}
  secret_key: ${AMPLITUDE_SECRET_KEY}
  environment: ${AMPLITUDE_ENVIRONMENT:-local}
  deployment: ${AMPLITUDE_DEPLOYMENT:-dev}
  base_url: "https://amplitude.com/api/2"
  
# Raw Tables Configuration (add to existing section)
raw_tables:
  amplitude_raw_events:
    schema: raw
    table: amplitude_raw_events
    columns:
      - id
      - ingestion_timestamp
      - raw
      - insert_id  # Generated column, not inserted
    batch_size: 1000
    incremental_load: true  # Load only new data per run
```

### 5. Integration with run_etl.py

**Add to main orchestration script**:
```python
# Add import
from src.etl.raw import AmplitudeETL

# Add to ETL process lists
raw_etl_processes = [
    AmplitudeETL,  # Run first to populate raw tables
]

raw_to_staging_processes = [
    # Existing processes...
    EventsETL,
    CGInstructionETL,
    # etc.
]

# Main execution
def main():
    # Run raw ETL processes
    logger.info("Starting Raw ETL Processes...")
    raw_results = []
    for etl_class in raw_etl_processes:
        success = run_etl_process(etl_class, config_manager)
        raw_results.append((etl_class.__name__, success))
    
    # Run raw-to-staging ETL processes
    logger.info("Starting Raw-to-Staging ETL Processes...")
    # ... existing code
```

## Error Handling Strategy

### Validation Failures
```python
def validate(self, data: pd.DataFrame) -> bool:
    """Validate and log issues"""
    if data.empty:
        validation_failure = {
            'target_schema': self.target_schema,
            'target_table': self.target_table,
            'target_row_id': None,
            'issue_type': 'No Data Extracted',
            'target_column': None,
            'target_column_value': None,
            'is_resolved': False,
            'created_at': datetime.now()
        }
        
        self.postgres_client.update_table(
            df=pd.DataFrame([validation_failure]),
            table_name='issue_log',
            schema='data_issues',
            use_s3=False,
            id_auto_generated=True,
            primary_key_column='id'
        )
        return False
    return True
```

### API Errors
- Use retry logic with exponential backoff (inherited from RawETL)
- Log all API errors with full context
- Fail gracefully and return False from run()

### Database Errors
- Handled by PostgresClient with built-in retry logic
- Transaction rollback on failure
- Detailed error logging

## Testing Strategy

### Unit Tests
- Test RawETL base class abstract methods
- Test AmplitudeETL extraction logic
- Test transformation logic
- Test validation logic
- Mock Amplitude API responses

### Integration Tests
- Test full ETL flow with test database
- Test batch processing with various data volumes
- Test error scenarios (empty data, API failures)
- Test date range calculation

### Performance Tests
- Test with 10,000 row dataset (expected daily volume)
- Measure batch insertion performance
- Optimize batch_size parameter if needed

## Post-Implementation Notes

> **⚠️ Important**: During implementation and testing, we discovered that PostgreSQL generated columns require special handling. See the "Post-Implementation Changes" section in IMPLEMENTATION_TESTS.md for details on how we resolved the `insert_id` generated column issue by creating a custom `load()` method in AmplitudeETL.

---

## Implementation Steps

### Phase 1: Base Infrastructure
1. Create `src/etl/base/raw_etl.py`
   - Implement abstract base class
   - Add retry logic
   - Add common load pattern for JSONB data
   
2. Create `src/etl/raw/` directory structure
   - Create `__init__.py`
   - Set up package imports

### Phase 2: Amplitude Implementation
3. Create `src/etl/raw/amplitude_etl.py`
   - Implement AmplitudeETL class
   - Add extract logic using AmplitudeClient
   - Add minimal transform logic
   - Add validation logic
   - Add load logic using PostgresClient

4. Update configuration
   - Add Amplitude config to `etl_config.yaml`
   - Add environment variables to `.env`

### Phase 3: Integration
5. Update `src/etl/__init__.py`
   - Add RawETL export
   - Add AmplitudeETL export

6. Update `src/main/run_etl.py`
   - Import AmplitudeETL
   - Add to orchestration flow
   - Add logging for raw ETL processes

### Phase 4: Testing & Documentation
7. Create test files
   - Unit tests for RawETL
   - Integration tests for AmplitudeETL
   - Performance tests with sample data

8. Create `IMPLEMENTATION_TESTS.md`
   - Document test scenarios
   - Document test results
   - Document any issues found and resolved

## Database Schema Confirmation

The SQL schema provided defines:
```sql
CREATE TABLE IF NOT EXISTS raw.amplitude_raw_events (
  id                   bigserial PRIMARY KEY,
  ingestion_timestamp  timestamptz NOT NULL DEFAULT now(),
  raw                  jsonb       NOT NULL,
  insert_id            text GENERATED ALWAYS AS (COALESCE(raw->>'$insert_id', raw->>'insert_id')) STORED
);
```

**ETL Considerations**:
- Only insert `raw` column (id auto-generated, ingestion_timestamp has default, insert_id is generated)
- JSONB data must be valid JSON (validation happens at database level)
- insert_id extraction handled by database, not ETL
- **JSONB Handling**: Use `psycopg2.extras.Json` adapter to wrap JSON objects for proper type casting

## Performance Considerations

### Expected Daily Volume: 10,000 events

**Batch Size Optimization**:
- Default: 1000 rows per batch = 10 batches/day
- Each batch: ~1-2 seconds insertion time
- Total daily load time: ~10-20 seconds
- Well within acceptable performance range

**Memory Management**:
- NDJSON parsing: Stream line-by-line if volume increases
- DataFrame creation: Process in chunks if needed
- Current approach suitable for 10K rows

**Future Scaling** (if volume increases to 100K+ events):
- Implement streaming NDJSON parsing
- Increase batch_size to 5000-10000
- Consider parallel batch processing
- Monitor database connection pool

## Monitoring & Logging

### Log Levels
- INFO: Normal ETL flow, row counts, timing
- WARNING: Retry attempts, non-critical issues
- ERROR: Failed extractions, validation failures
- DEBUG: Detailed API responses, batch details

### Metrics to Track
- Number of events extracted
- Number of events loaded
- Extraction time
- Load time
- Batch processing time
- API response times
- Validation failure count

### Success Criteria
- ✅ All events from yesterday successfully extracted
- ✅ All events loaded into raw table
- ✅ No data loss
- ✅ Execution time < 1 minute for 10K events
- ✅ Proper error logging and alerting

## Rollback Plan

If issues arise during implementation:
1. Remove AmplitudeETL from `run_etl.py` orchestration
2. Keep base RawETL class for future use
3. Raw table data persists (no schema changes)
4. No impact on existing raw-to-staging ETL processes

## Post-Implementation

### Downstream Processing
After raw data is loaded, downstream SQL functions handle:
- `staging.fn_parse_raw_to_events()` - Parse raw JSONB to staging table
- `staging.fn_refresh_dedup()` - Deduplicate events
- `dimension.fn_users_scd2_update()` - Update user dimensions

### Scheduling
- Manual execution via `run_etl.py` initially
- Future: Add to cron/scheduler for daily automated runs
- Recommended schedule: Daily at 2 AM (after yesterday's data is complete)

## Success Metrics

- ✅ RawETL base class created and tested
- ✅ AmplitudeETL class created and tested
- ✅ Configuration properly integrated
- ✅ Orchestration working in run_etl.py
- ✅ 10,000 test events loaded successfully
- ✅ Error handling validated
- ✅ Documentation complete


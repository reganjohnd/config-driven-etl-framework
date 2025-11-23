# RESEARCH.md - Amplitude Raw ETL Creation

## Overview
This document outlines the research findings for implementing an ETL process to extract data from the Amplitude Export API and load it into PostgreSQL raw tables using JSONB columns.

## Codebase Structure Analysis

### ETL Architecture Pattern
The codebase follows a hierarchical ETL structure with three main layers:

1. **BaseETL** (`src/etl/base/base_etl.py`)
   - Abstract base class for all ETL processes
   - Generic type system: `BaseETL[T, R]` where T is input type, R is output type
   - Provides common functionality: logging, batch ID generation, retry logic
   - Implements the standard ETL flow: extract → transform → load

2. **RawETL** (`src/etl/base/raw_etl.py`)
   - Specialized base class for extracting data from external sources into raw database tables
   - Inherits from BaseETL with type `BaseETL[Any, pd.DataFrame]`
   - Designed for external data extraction (APIs, S3, files, etc.) and raw database loading
   - Includes retry logic with exponential backoff for external service calls
   - **Architecture Note**: RawETL and RawToStagingETL are at the same hierarchy level - both inherit directly from BaseETL

3. **RawToStagingETL** (`src/etl/base/raw_to_staging_etl.py`)
   - Specialized for loading raw data into staging tables
   - Type: `BaseETL[Dict[str, Any], pd.DataFrame]`
   - Handles database-to-database transformations
   - Includes validation methods for data quality
   - **Architecture Note**: RawToStagingETL and RawETL are at the same hierarchy level - both inherit directly from BaseETL

### Configuration Management
- **ConfigManager** (`data_utilities/src/configurations/config_manager.py`)
  - Centralized configuration management using YAML files
  - Environment-specific and deployment-specific overrides
  - Supports environment variable substitution
  - Configuration structure in `config/etl_config.yaml`

### Database Integration
- **PostgresClient** (`resource_handler.aws.postgres`)
  - Handles database connections and operations
  - Supports both direct connections and S3-based loading
  - Includes methods for table replacement and incremental loading
  - Batch processing capabilities for large datasets

### Logging System
- **Postgres Logger** (`data_utilities.src.log_management.postgres_log_handler`)
  - Database-based logging for ETL processes
  - Structured logging with metadata (table_name, batch_id)
  - Integration with ETL processes for comprehensive audit trails

## Amplitude API Integration

### Current Implementation Context
Based on `test_export_api.py`, the Amplitude Export API integration includes:

1. **AmplitudeClient** (`src.resource_handler.amplitude.amplitude_client`)
   - Handles API authentication with API_KEY and SECRET_KEY
   - Supports insecure TLS connections (ca_bundle=False)
   - Methods for downloading raw event data via Export API

2. **Export API Endpoint**
   - **Export API**: `https://amplitude.com/api/2/export` (confirmed working)
   - Date range parameters: `start` and `end` (format: YYYYMMDDTHH)
   - Returns ZIP file containing gzipped JSONL files
   - Authentication: Basic Auth with base64 encoded credentials

3. **Data Processing**
   - Downloads ZIP file from Export API
   - **Preferred**: Use NDJSON file output (simpler for ETL processing)
   - Alternative: Extract and process gzipped JSONL files from ZIP
   - Handles JSON event data with comprehensive metadata
   - Retry logic with exponential backoff for rate limiting
   - Error handling for HTTP status codes

4. **Export API Response Structure**
   - Returns ZIP file containing multiple `.gz` files
   - **Recommended**: Use NDJSON file output for direct ETL processing
   - Each line contains one complete JSON event object
   - Each event includes comprehensive metadata:
     - `event_type`, `amplitude_id`, `user_id`, `device_id`
     - `client_event_time`, `server_upload_time`, `event_time`
     - `event_properties`, `user_properties`, `groups`
     - `$insert_id` or `insert_id` for deduplication
     - Platform, device, location metadata

### Amplitude Export API Capabilities
- **Date Range Filtering**: The API supports `start` and `end` parameters for extracting data from specific date ranges
- **Yesterday's Events**: Can extract data for yesterday by setting both parameters to the previous day's date
- **Data Formats**: Returns ZIP files containing gzipped JSONL files + NDJSON file output
- **Rate Limiting**: Implements retry logic with exponential backoff for 429 status codes
- **Data Volume**: Can handle large volumes of event data efficiently through ZIP compression
- **ETL Optimization**: NDJSON format preferred for direct ETL processing (no decompression needed)

## Database Schema Requirements

### Raw Tables Structure
Based on the provided SQL schema, the Amplitude raw data structure includes:

1. **Raw Schema** (`raw.amplitude_raw_events`)
   - **Purpose**: Immutable landing zone for raw JSON data
   - **Columns**: 
     - `id` (bigserial PRIMARY KEY)
     - `ingestion_timestamp` (timestamptz, default now())
     - `raw` (jsonb, stores complete event JSON)
     - `insert_id` (generated column for deduplication)
   - **Indexes**: ingestion_timestamp, insert_id, optional GIN on raw

2. **Staging Schema** (`staging.amplitude_events`)
   - **Purpose**: Parsed and flattened event data
   - **Columns**: Comprehensive event metadata including:
     - Core fields: `amplitude_id`, `user_id`, `device_id`, `event_type`
     - Timestamps: `client_event_time`, `server_upload_time`, `event_time`
     - Properties: `event_properties`, `user_properties`, `groups`
     - Platform data: `platform`, `os_name`, `device_family`, etc.
     - Location data: `country`, `region`, `city`
     - Full raw payload preserved in `raw` column
   - **Indexes**: Multiple indexes for performance and deduplication

3. **Dimension Schema** (`dimension.amplitude_users_scd2`)
   - **Purpose**: Slowly Changing Dimension for user properties
   - **SCD Type 2**: Tracks user property changes over time
   - **Columns**: `amplitude_id`, `user_id`, `props`, `valid_from`, `valid_to`, `is_current`

### JSONB Column Support
- PostgreSQL supports JSONB columns for efficient JSON storage and querying
- JSON data can be inserted directly into JSONB columns
- Supports indexing and complex queries on JSON data
- GIN indexes for full-text search on JSON content

## ETL Process Patterns

### Standard ETL Flow
1. **Extract**: Get data from source (API, database, file)
2. **Transform**: Clean, validate, and structure data
3. **Load**: Insert data into target database table
4. **Validate**: Check data quality and log issues

### Error Handling Patterns
- Retry logic with exponential backoff for transient failures
- Comprehensive logging at each ETL stage
- Validation failure logging to `data_issues.issue_log` table
- Graceful handling of connection timeouts and API rate limits

### Batch Processing
- Unique batch IDs for each ETL run
- Incremental loading support for large datasets
- Connection management to prevent timeouts

## Integration Requirements

### Resource Handler Package
- The `resource_handler` package is central to the codebase
- Provides database and API client abstractions
- Handles connection management and retry logic
- Supports both local and cloud environments

### Configuration Integration
- ETL processes must integrate with ConfigManager
- Support for environment-specific configurations
- Database connection parameters from config
- Logging configuration integration

### Testing Framework
- ETL processes include comprehensive testing
- Database connection testing before ETL execution
- Validation of data quality and completeness
- Error scenario testing

## Key Findings for Implementation

1. **ETL Structure**: Need to create a `RawETL` base class implementation that is abstract enough to handle various external data sources (APIs, S3, files, etc.)
2. **API Integration**: Use Amplitude Export API endpoint (`/api/2/export`) with date range filtering
3. **Database Schema**: Use provided SQL schema with `raw.amplitude_raw_events` table for JSONB storage
4. **Configuration**: Add Amplitude-specific configuration to `etl_config.yaml`
5. **Error Handling**: Implement retry logic and comprehensive logging
6. **Date Filtering**: Use Export API date parameters to extract yesterday's events only
7. **JSON Storage**: Store raw JSON data directly in JSONB column without transformation
8. **Architecture**: RawETL and RawToStagingETL are at the same hierarchy level - both inherit from BaseETL
9. **Data Processing**: Use NDJSON file output for direct ETL processing (preferred over ZIP extraction)
10. **Deduplication**: Use `insert_id` field for event deduplication
11. **Schema Evolution**: Support for future staging and dimension table processing

## Questions for Planning Phase

1. What specific Amplitude events/endpoints need to be extracted using the Export API?
2. What is the expected volume of data per day?
3. Should the ETL run on a schedule or be triggered manually?
4. What validation rules are needed for the raw JSON data?
5. How should duplicate events be handled?
6. What monitoring and alerting is needed for the ETL process?
7. How should the RawETL base class be designed to support future data sources (S3, files, other APIs)?
8. What is the structure of the Amplitude Export API response format for raw event data?
9. How should the ETL handle NDJSON file processing (preferred over ZIP extraction)?
10. What is the strategy for handling large volumes of event data efficiently?
11. How should the ETL integrate with the existing staging and dimension table processing?
12. What error handling is needed for API rate limits and network issues?

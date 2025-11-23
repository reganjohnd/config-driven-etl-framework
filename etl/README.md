# Config-Driven ETL Framework

A modular, production-grade ETL framework demonstrating best-practice data engineering architecture. This framework is fully config-driven, enabling flexible, reusable, and environment-agnostic data workflows through YAML configuration files.

## Overview

This ETL framework provides a robust, scalable solution for data extraction, transformation, and loading operations. It follows a three-tier architecture:

- **Raw Layer**: Ingests data from external sources (APIs, databases, files)
- **Staging Layer**: Validates and standardizes raw data
- **Analytics Layer**: Transforms staging data into dimensional models for analytics

## Key Features

- **Configuration-Driven**: All pipelines defined in YAML configuration files
- **Modular Architecture**: Base classes enable easy extension for new data sources
- **Data Validation**: Built-in validation with detailed error logging
- **Incremental & Full Load Support**: Configurable loading strategies
- **Environment Agnostic**: Supports local, cloud, and production environments
- **Comprehensive Logging**: Structured logging for monitoring and debugging
- **Error Handling**: Robust retry logic and connection management

## Architecture

```
┌─────────────┐
│  External   │
│   Sources   │
│ (APIs, DBs) │
└──────┬──────┘
       │
       ▼
┌─────────────────┐
│   Raw Layer      │
│ (raw schema)     │
└──────┬──────────┘
       │
       ▼
┌─────────────────┐
│ Staging Layer   │
│ (staging schema) │
└──────┬──────────┘
       │
       ▼
┌─────────────────┐
│ Analytics Layer │
│ (dim/fact tables)│
└─────────────────┘
```

## Project Structure

```
dfly_etl/
├── config/                 # Configuration files
│   ├── etl_config.yaml     # Main configuration
│   ├── etl_config.cloud.yaml
│   └── etl_config.prod.yaml
├── src/
│   ├── etl/
│   │   ├── base/           # Base ETL classes
│   │   ├── raw/            # Raw ETL implementations
│   │   ├── raw_to_staging/ # Raw-to-staging ETLs
│   │   └── staging_to_analytics/ # Staging-to-analytics ETLs
│   └── main/
│       ├── run_etl.py      # Main execution script
│       └── execute_etl.sh  # Shell script wrapper
├── documentation/          # Project documentation
└── requirements.txt        # Python dependencies
```

## Installation

### Prerequisites

- Python 3.8+
- PostgreSQL database
- Access to required external data sources (if applicable)

### Setup

1. Clone the repository:
```bash
git clone <repository-url>
cd config-driven-etl-framework/dfly_etl
```

2. Create a virtual environment:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

4. Configure environment variables:
```bash
cp .env.example .env
# Edit .env with your database credentials and API keys
```

5. Update configuration files:
- Edit `config/etl_config.yaml` with your database and source system settings
- Configure table mappings and transformations as needed

## Configuration

The framework uses YAML configuration files to define all ETL processes. Key configuration sections:

### Database Configuration
```yaml
database:
  environment: ${DB_ENVIRONMENT:-local}
  deployment: ${DB_DEPLOYMENT:-dev}
  dbname: ${DB_NAME:-etl_analytics}
  user: ${DB_USER:-etl_user}
  password: ${DB_PASSWORD}
  host: ${DB_HOST:-localhost}
  port: ${DB_PORT:-5432}
```

### Table Configuration
Each table is configured with:
- Source and target schemas/tables
- Column mappings
- Transformation rules
- Validation rules
- Incremental load settings

See `config/etl_config.yaml` for detailed examples.

## Usage

### Running ETL Processes

Execute the main ETL pipeline:
```bash
python src/main/run_etl.py
```

Or use the shell script:
```bash
./src/main/execute_etl.sh
```

### Running Individual ETL Classes

```python
from src.etl import EventsETL
from resource_handler.aws.postgres import PostgresClient

# Initialize database client
client = PostgresClient(...)

# Run ETL
etl = EventsETL(client)
success = etl.run()
```

## Environment Variables

Required environment variables (see `.env.example`):

- `DB_NAME`: Database name
- `DB_USER`: Database user
- `DB_PASSWORD`: Database password
- `DB_HOST`: Database host
- `DB_PORT`: Database port
- `AMPLITUDE_API_KEY`: Amplitude API key (if using Amplitude)
- `AMPLITUDE_SECRET_KEY`: Amplitude secret key (if using Amplitude)

## Extending the Framework

### Creating a New Raw ETL

1. Create a new class inheriting from `RawETL`:
```python
from src.etl.base.raw_etl import RawETL

class MySourceETL(RawETL):
    def extract(self):
        # Implement extraction logic
        pass
    
    def transform(self, data):
        # Implement transformation logic
        pass
```

2. Add configuration to `etl_config.yaml`:
```yaml
raw_tables:
  my_source_table:
    schema: raw
    table: my_source_table
    columns: [...]
```

### Creating a New Staging ETL

1. Create a class inheriting from `RawToStagingETL` or `StagingToAnalyticsETL`
2. Implement required methods
3. Add configuration to the appropriate section in `etl_config.yaml`

## Data Quality

The framework includes built-in data quality checks:
- Required field validation
- Data type validation
- Referential integrity checks
- Business rule validation

Validation failures are logged to `data_issues.issue_log` table for review.

## Logging

The framework uses structured logging:
- Human-readable logs: `logs/human.log`
- Structured logs (JSON): `logs/structured.log`

Log levels can be configured in the configuration file.

## Best Practices

1. **Use Environment Variables**: Never hardcode credentials
2. **Version Control**: Keep configuration files in version control (excluding secrets)
3. **Testing**: Test ETL processes in development before production
4. **Monitoring**: Regularly review logs and validation failures
5. **Documentation**: Document custom transformations and business rules

## Dependencies

Key dependencies:
- `pandas`: Data manipulation
- `SQLAlchemy`: Database operations
- `psycopg2-binary`: PostgreSQL adapter
- `PyYAML`: Configuration file parsing
- `python-dotenv`: Environment variable management

See `requirements.txt` for complete list.

## Contributing

This is a demonstration repository. For production use:
1. Review and adapt configuration to your needs
2. Implement proper security measures
3. Add comprehensive testing
4. Set up CI/CD pipelines
5. Configure monitoring and alerting

## License

[Specify your license here]

## Support

For questions or issues, please refer to the documentation in the `documentation/` directory or create an issue in the repository.

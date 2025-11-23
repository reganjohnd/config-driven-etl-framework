# Config-Driven ETL Framework

This project demonstrates a production-grade ETL framework built around the principle that data pipelines should be defined by configuration, not code. Rather than hardcoding transformations and connections, everything from database schemas to API endpoints is specified in YAML configuration files. This approach makes the system flexible, maintainable, and environment-agnostic—the same codebase runs seamlessly across local development, cloud environments, and production without modification.

The framework follows a three-tier architecture that separates concerns cleanly. Data flows from external sources into a raw layer where it's stored with minimal transformation, preserving the original payload for audit and reprocessing. From there, it moves to a staging layer where validation and standardisation occur, ensuring data quality before it reaches the analytics layer. Finally, the analytics layer transforms staging data into dimensional models optimised for reporting and analysis. This separation allows each layer to evolve independently and makes debugging much easier when issues arise.

## Core Components

The framework is built on several core components that work together to provide a robust and extensible ETL system. Each component plays a specific role in making the framework maintainable, testable, and production-ready.

### Resource Handler Package

The `resource_handler` package serves as scaffolding that facilitates streamlined interaction with external services such as AWS and Amplitude. Rather than scattering database connection logic and API client code throughout the ETL classes, all external resource access flows through this package. The `PostgresClient` handles all database operations—from simple queries to batch loading strategies—while providing consistent error handling and connection management. Similarly, API integrations like the Amplitude Export API are abstracted through dedicated clients that handle authentication, retries, and rate limiting transparently. This design means adding a new data source doesn't require touching existing ETL code; you just implement a new resource handler and reference it in configuration. The package standardises interactions with external systems, ensuring consistent patterns across all integrations.

### Data Utilities & Config Manager

The `data_utilities` package provides core functionality for managing configurations throughout the framework. The `ConfigManager` reads YAML files and handles environment-specific overrides, making it trivial to switch between development and production settings. It also supports environment variable substitution, so sensitive credentials never appear in configuration files. The logging system provides both human-readable logs for development and structured JSON logs for production monitoring, with automatic integration into database tables for long-term audit trails. This infrastructure ensures that configuration management and logging are consistent across all ETL processes, reducing the cognitive load on developers and making the system easier to operate.

### Base ETL Classes

The foundation of the framework lies in its base ETL classes, which define the standard patterns that all ETL processes follow. The `BaseETL` class provides the abstract interface and common functionality like batch ID generation, logging setup, and the standard extract-transform-load workflow. Specialised classes like `RawETL`, `RawToStagingETL`, and `StagingToAnalyticsETL` extend this base to add layer-specific logic while maintaining a consistent interface. This inheritance hierarchy means that every ETL class automatically inherits robust error handling, retry logic, and comprehensive logging. The base classes encapsulate the infrastructure concerns, allowing developers to focus on implementing the business logic specific to their data sources and transformations.

## Key Features

### Configuration-Driven Architecture

The framework is fully configuration-driven, meaning every pipeline, table mapping, and transformation rule is defined in YAML files. This makes it possible to modify data flows without touching Python code, which is especially valuable when business requirements change frequently. Rather than digging through code to understand how data moves through the system, you can read the configuration files to see exactly what's happening. This approach also makes it easy to version control your data pipelines alongside your code, and to create environment-specific configurations that adapt to different deployment scenarios.

### Modular Architecture

The modular architecture uses base classes that encapsulate common ETL patterns, so extending the framework for new data sources typically requires implementing just a few methods. Each new ETL class inherits robust error handling, retry logic, and logging automatically, which means you can focus on the unique aspects of your data source rather than reinventing infrastructure. The base classes provide a consistent interface across all ETL processes, making it easy for team members to understand and maintain code written by others. This design also makes testing straightforward, since you can mock the base class methods and focus on testing your specific transformation logic.

### Data Validation

Data validation is built into every stage of the pipeline. The framework performs comprehensive checks on required fields, data types, referential integrity, and business rules. When validation fails, issues are logged to a dedicated `data_issues.issue_log` table rather than stopping the entire process, allowing data engineers to monitor quality over time and address problems incrementally. This approach recognises that real-world data is messy, and the system should be resilient enough to handle edge cases gracefully. The validation framework is extensible, so you can add custom validation rules for domain-specific requirements without modifying core ETL classes.

### Incremental & Full Load Support

The framework supports both incremental and full load strategies, configurable per table through the YAML configuration. Incremental loads use date-based filtering to process only new or changed records, which is essential for handling large datasets efficiently. Full loads replace entire tables when needed, useful for dimension tables or when reprocessing historical data. The system automatically manages batch IDs and load timestamps, making it easy to track data lineage and troubleshoot issues. This flexibility means you can optimise each table's loading strategy based on its characteristics—fact tables might use incremental loads to stay current, while small dimension tables might use full loads for simplicity.

### Environment Agnostic

Environment agnosticism was a key design goal. The same codebase runs identically whether you're developing locally, testing in a cloud environment, or running in production. Configuration files handle the differences—database connection strings, API endpoints, and file paths all adapt based on environment variables. This eliminates the "works on my machine" problem and makes deployments predictable. You can test your ETL processes locally against a development database, then deploy to production with confidence that the code will behave the same way. The framework also supports multiple configuration files (like `etl_config.cloud.yaml` and `etl_config.prod.yaml`) that override base settings for specific environments.

### Comprehensive Logging & Error Handling

Comprehensive logging and error handling ensure the system is production-ready. Structured logging captures not just what happened, but also context like table names, batch IDs, and row counts. When errors occur, the framework implements retry logic with exponential backoff for transient failures like network timeouts or API rate limits. Connection management prevents resource leaks, and all database operations use parameterised queries to prevent SQL injection vulnerabilities. The logging system writes both human-readable logs for development and structured JSON logs for production monitoring, with automatic integration into database tables for long-term audit trails. This dual approach means developers can quickly scan logs during development, while production monitoring systems can parse structured logs for automated alerting and dashboards.

## Architecture

The framework follows a layered architecture that separates raw data ingestion, staging transformations, and analytics modeling:

```
External Sources (APIs, Databases)
         ↓
    Raw Layer (preserves original data)
         ↓
  Staging Layer (validates & standardises)
         ↓
 Analytics Layer (dimensional models)
```

Each layer has its own schema and ETL classes, but they all inherit from common base classes that provide shared functionality. The base `BaseETL` class defines the standard extract-transform-load pattern, while specialized classes like `RawETL`, `RawToStagingETL`, and `StagingToAnalyticsETL` add layer-specific logic. This inheritance hierarchy means new ETL implementations are concise and focused on business logic rather than infrastructure concerns.

## Project Structure

The codebase is organised to reflect the three-tier architecture. Base ETL classes live in `src/etl/base/`, providing the foundation that all other ETL classes build upon. Concrete implementations are organized by layer: `raw/` for external source integrations, `raw_to_staging/` for initial transformations, and `staging_to_analytics/` for dimensional modeling. Configuration files in `config/` define all pipelines, with environment-specific overrides for different deployment scenarios. The `data_utilities/` directory contains shared utilities for configuration management and logging that are used throughout the framework.

This structure makes it easy to understand the codebase at a glance. When you need to add a new data source, you know exactly where to look—the raw layer for extraction, the raw_to_staging layer for initial transformation, and so on. The separation of concerns also means you can modify one layer without worrying about breaking another, which is crucial for maintaining a system as it grows.

## Design Philosophy

This framework was built with the understanding that data engineering is as much about maintainability as it is about functionality. Real-world ETL systems need to evolve constantly as business requirements change, new data sources appear, and data quality issues are discovered. By making everything configuration-driven and building on a solid base of reusable components, the framework stays flexible without becoming brittle. The extensive logging and validation ensure that when problems do occur—and they will—you have the information needed to diagnose and fix them quickly.

The modular architecture means the framework can grow organically. Adding support for a new API or database doesn't require refactoring existing code; you just implement the new resource handler and add configuration entries. This extensibility is essential for production systems that need to adapt to changing business needs without constant rewrites.

## Potential Improvements

While the framework is production-ready as it stands, there are always opportunities to enhance and refine the architecture. I've documented several areas where the system could be extended or improved, covering architectural enhancements, configuration management refinements, and validation framework improvements. These documents outline potential future work that would make the framework even more robust and feature-rich.

### Configuration-Driven Constants

Currently, some ETL classes define constants directly in the code (like PostgreSQL integer limits, date ranges, and validation thresholds in the staging-to-analytics ETL files). For example, `events_etl.py` defines constants such as `POSTGRES_INT_MIN`, `POSTGRES_INT_MAX`, `MIN_DATE_ID`, and `MAX_DATE_ID` at the module level, while `persons_etl.py` has hardcoded validation values like year ranges (1900-2100) and month/day limits (1-12, 1-31) embedded in the validation logic. These should ideally be moved to the configuration files and consumed through the `ConfigManager`, making them environment-specific and easier to maintain without code changes. This would further align the framework with its configuration-driven philosophy and make it easier to adjust validation rules and constraints as business requirements evolve.

The documentation includes detailed analysis and implementation plans for:

- **[Architecture Improvements](etl/documentation/potential_improvements/architecture.md)**: Proposals for enhancing the overall system architecture, including performance optimisations, scalability considerations, and design pattern refinements.

- **[Configuration Enhancements](etl/documentation/potential_improvements/configuration.md)**: Ideas for expanding the configuration system to support more complex scenarios, dynamic configuration loading, and improved validation of configuration files.

- **[Validation Refactoring](etl/documentation/potential_improvements/validation_refactoring_plan.md)**: A comprehensive plan for refactoring the validation framework to make it more modular, extensible, and easier to maintain as validation requirements grow.

These documents represent thoughtful analysis of how the framework could evolve, balancing new capabilities with the core principles of maintainability and simplicity that make the current design effective.

import logging
from typing import Dict, Any
from src.etl import (
    AmplitudeETL,
    EventsETL,
    GroupsETL,
    PersonsETL
)
from src.etl.staging_to_analytics import (
    AnalyticsEventsETL,
    AnalyticsPersonsETL,
    AnalyticsGroupsETL
)
from resource_handler.aws.postgres import PostgresClient
from data_utilities.src.configurations.config_manager import ConfigManager

# Initialize config manager
config_manager = ConfigManager()

# Configure logging
log_config = config_manager.get_logging_config()
logging.basicConfig(
    level=getattr(logging, log_config['level']),
    format=log_config['format']
)
logger = logging.getLogger(__name__)

def run_etl_process(etl_class, config_manager: ConfigManager, max_retries: int = 2) -> bool:
    """
    Run a single ETL process with retry logic for connection failures.
    
    Args:
        etl_class: The ETL class to instantiate
        config_manager: ConfigManager instance to create fresh database connection
        max_retries: Maximum number of retry attempts for connection failures
        
    Returns:
        bool: True if the process was successful
    """
    for attempt in range(max_retries + 1):
        try:
            # Create a fresh database connection for each ETL process to prevent timeouts
            db_config = config_manager.get_database_config()
            postgres_client = PostgresClient(
                environment=db_config.get('environment', 'local'),
                deployment=db_config.get('deployment', 'dev'),
                env_file_path=db_config.get('env_file_path', '.env'),
                dbname=db_config.get('dbname', 'etl_analytics'),
                user=db_config.get('user', 'etl_user'),
                password=db_config.get('password', ''),
                host=db_config.get('host', 'localhost'),
                port=db_config.get('port', 5432),
                use_direct_connection=db_config.get('use_direct_connection', True)
            )
            
            # Create ETL instance with fresh connection
            etl = etl_class(postgres_client)
            
            # Run the ETL process
            success = etl.run()
            
            if success:
                if attempt > 0:
                    logger.info(f"Successfully completed {etl_class.__name__} process on retry attempt {attempt + 1}")
                else:
                    logger.info(f"Successfully completed {etl_class.__name__} process")
                return True
            else:
                logger.error(f"Failed to complete {etl_class.__name__} process")
                return False
                
        except Exception as e:
            error_msg = str(e).lower()
            is_connection_error = any(keyword in error_msg for keyword in [
                'connection', 'timeout', 'network', 'host', 'port', 'refused'
            ])
            
            if is_connection_error and attempt < max_retries:
                logger.warning(f"Connection error in {etl_class.__name__} process (attempt {attempt + 1}/{max_retries + 1}): {str(e)}")
                logger.info(f"Retrying {etl_class.__name__} process in 10 seconds...")
                import time
                time.sleep(10)  # Wait 10 seconds before retry
                continue
            else:
                logger.error(f"Error in {etl_class.__name__} process: {str(e)}")
                return False
    
    return False

def main():
    # Fetch database configuration from config
    db_config = config_manager.get_database_config()
    
    # Test initial connection to ensure database is accessible
    try:
        test_client = PostgresClient(
            environment=db_config.get('environment', 'local'),
            deployment=db_config.get('deployment', 'dev'),
            env_file_path=db_config.get('env_file_path', '.env'),
            dbname=db_config.get('dbname', 'etl_analytics'),
            user=db_config.get('user', 'etl_user'),
            password=db_config.get('password', ''),
            host=db_config.get('host', 'localhost'),
            port=db_config.get('port', 5432),
            use_direct_connection=db_config.get('use_direct_connection', True)
        )
        
        # Test connection with a simple query
        test_result = test_client.query_database("SELECT 1 as test")
        if test_result is not None:
            logger.info("Initial database connection test successful")
        else:
            logger.error("Initial database connection test failed")
            return False
            
    except Exception as e:
        logger.error(f"Failed to establish initial database connection: {str(e)}")
        logger.error("Please check your database connection and credentials")
        return False

    # List of raw ETL processes to run (extract from external sources)
    raw_etl_processes = [
        AmplitudeETL,  # Extract raw Amplitude events
    ]
    
    # List of raw-to-staging ETL processes to run
    raw_to_staging_processes = [
        EventsETL,
        GroupsETL,
        PersonsETL,
    ]
    
    # List of staging-to-analytics ETL processes to run
    # Dimension tables should be loaded before fact tables to ensure proper validation
    staging_to_analytics_processes = [
        # Dimension tables first
        AnalyticsPersonsETL,
        AnalyticsGroupsETL,
        # Fact tables after dimensions are loaded
        AnalyticsEventsETL,
    ]
    
    # Run raw ETL processes
    logger.info("Starting Raw ETL Processes (External Sources)...")
    raw_etl_results = []
    for etl_class in raw_etl_processes:
        success = run_etl_process(etl_class, config_manager)
        raw_etl_results.append((etl_class.__name__, success))
        
        # Add a small delay between processes to allow connection cleanup
        import time
        time.sleep(1)
    
    # Log raw ETL results
    logger.info("Raw ETL Process Results:")
    for etl_name, success in raw_etl_results:
        status = "SUCCESS" if success else "FAILED"
        logger.info(f"{etl_name}: {status}")
    
    # Run raw-to-staging ETL processes
    logger.info("Starting Raw-to-Staging ETL Processes...")
    raw_to_staging_results = []
    for etl_class in raw_to_staging_processes:
        success = run_etl_process(etl_class, config_manager)
        raw_to_staging_results.append((etl_class.__name__, success))
        
        # Add a small delay between processes to allow connection cleanup
        time.sleep(1)
    
    # Log raw-to-staging results
    logger.info("Raw-to-Staging ETL Process Results:")
    for etl_name, success in raw_to_staging_results:
        status = "SUCCESS" if success else "FAILED"
        logger.info(f"{etl_name}: {status}")
    
    # Run staging-to-analytics ETL processes
    logger.info("Starting Staging-to-Analytics ETL Processes...")
    staging_to_analytics_results = []
    for etl_class in staging_to_analytics_processes:
        success = run_etl_process(etl_class, config_manager)
        staging_to_analytics_results.append((etl_class.__name__, success))
        
        # Add a small delay between processes to allow connection cleanup
        import time
        time.sleep(1)
    
    # Log staging-to-analytics results
    logger.info("Staging-to-Analytics ETL Process Results:")
    for etl_name, success in staging_to_analytics_results:
        status = "SUCCESS" if success else "FAILED"
        logger.info(f"{etl_name}: {status}")
    
    # Log overall summary
    total_raw = len(raw_etl_results)
    successful_raw = sum(1 for _, success in raw_etl_results if success)
    total_raw_to_staging = len(raw_to_staging_results)
    successful_raw_to_staging = sum(1 for _, success in raw_to_staging_results if success)
    total_staging_to_analytics = len(staging_to_analytics_results)
    successful_staging_to_analytics = sum(1 for _, success in staging_to_analytics_results if success)
    
    logger.info("="*50)
    logger.info("OVERALL ETL SUMMARY")
    logger.info("="*50)
    logger.info(f"Raw ETL: {successful_raw}/{total_raw} processes completed successfully")
    logger.info(f"Raw-to-Staging: {successful_raw_to_staging}/{total_raw_to_staging} processes completed successfully")
    logger.info(f"Staging-to-Analytics: {successful_staging_to_analytics}/{total_staging_to_analytics} processes completed successfully")
    logger.info("="*50)

if __name__ == "__main__":
    main()
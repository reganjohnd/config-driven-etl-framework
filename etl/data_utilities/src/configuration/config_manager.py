import yaml
from typing import Dict, Any, Optional, Union, Literal
import os
from pathlib import Path
import re

class ConfigManager:
    """
    A flexible configuration manager for ETL and data processing applications.
    
    This class provides a centralized way to manage configuration settings across
    different data processing applications. It supports loading configurations
    from YAML files and provides methods to access different configuration sections.
    
    Attributes:
        config_path (str): Path to the configuration file
        config (Dict[str, Any]): The loaded configuration dictionary
    """
    
    # Type definitions for environment and deployment
    Environment = Literal['local', 'cloud']
    Deployment = Literal['dev', 'prod']
    
    def __init__(
        self,
        config_path: Optional[str] = None,
        environment: Environment = 'local',
        deployment: Deployment = 'dev'
    ):
        """
        Initialize the ConfigManager.
        
        Args:
            config_path (Optional[str]): Path to the configuration file. If not provided,
                will default to 'config/etl_config.yaml'
            environment (Environment): The environment to use ('local' or 'cloud')
            deployment (Deployment): The deployment environment ('dev' or 'prod')
        """
        if environment not in ['local', 'cloud']:
            raise ValueError('Environment must be either "local" or "cloud"')
            
        if deployment not in ['dev', 'prod']:
            raise ValueError('Deployment must be either "dev" or "prod"')
            
        self.environment = environment
        self.deployment = deployment
        self.config_path = config_path or 'config/etl_config.yaml'
        self.config = self._load_config()
    
    def _substitute_env_vars(self, value):
        """
        Recursively substitute environment variables in config values.
        Supports ${VAR_NAME:-default} syntax.
        """
        pattern = re.compile(r"\$\{([^:}]+)(:-([^}]*))?\}")
        if isinstance(value, dict):
            return {k: self._substitute_env_vars(v) for k, v in value.items()}
        elif isinstance(value, list):
            return [self._substitute_env_vars(v) for v in value]
        elif isinstance(value, str):
            def replacer(match):
                var_name = match.group(1)
                default = match.group(3) if match.group(3) is not None else ""
                return os.environ.get(var_name, default)
            return pattern.sub(replacer, value)
        else:
            return value
    
    def _load_config(self) -> Dict[str, Any]:
        """
        Load configuration from YAML file.
        
        Returns:
            Dict[str, Any]: The loaded configuration dictionary
            
        Raises:
            ValueError: If configuration file cannot be loaded
        """
        try:
            # Load base configuration
            with open(self.config_path, 'r') as f:
                base_config = yaml.safe_load(f)
            
            # Load environment-specific configuration if it exists
            env_config_path = f"config/etl_config.{self.environment}.yaml"
            if os.path.exists(env_config_path):
                with open(env_config_path, 'r') as f:
                    env_config = yaml.safe_load(f)
                    self._merge_configs(base_config, env_config)
            
            # Load deployment-specific configuration if it exists
            deploy_config_path = f"config/etl_config.{self.deployment}.yaml"
            if os.path.exists(deploy_config_path):
                with open(deploy_config_path, 'r') as f:
                    deploy_config = yaml.safe_load(f)
                    self._merge_configs(base_config, deploy_config)
            
            # Substitute environment variables recursively
            base_config = self._substitute_env_vars(base_config)
            return base_config
            
        except Exception as e:
            raise ValueError(f"Failed to load configuration from {self.config_path}: {str(e)}")
    
    def _merge_configs(self, base_config: Dict[str, Any], override_config: Dict[str, Any]) -> None:
        """
        Merge configuration overrides with base configuration.
        
        Args:
            base_config (Dict[str, Any]): Base configuration dictionary
            override_config (Dict[str, Any]): Configuration overrides
        """
        for key, value in override_config.items():
            if key in base_config and isinstance(value, dict) and isinstance(base_config[key], dict):
                self._merge_configs(base_config[key], value)
            else:
                base_config[key] = value
    
    def get_config_section(self, section_name: str) -> Dict[str, Any]:
        """
        Get a specific configuration section.
        
        Args:
            section_name (str): Name of the configuration section to retrieve
            
        Returns:
            Dict[str, Any]: The requested configuration section
            
        Raises:
            ValueError: If the section is not found
        """
        try:
            return self.config[section_name]
        except KeyError:
            raise ValueError(f"Configuration section not found: {section_name}")
    
    def get_database_config(self) -> Dict[str, Any]:
        """
        Get database configuration.
        
        Returns:
            Dict[str, Any]: Database configuration
            
        Raises:
            ValueError: If database configuration is not found
        """
        try:
            return self.config['database']
        except KeyError:
            raise ValueError("Database configuration not found")
    
    def get_aws_config(self) -> Dict[str, Any]:
        """
        Get AWS configuration.
        
        Returns:
            Dict[str, Any]: AWS configuration
            
        Raises:
            ValueError: If AWS configuration is not found
        """
        try:
            return self.config['aws']
        except KeyError:
            raise ValueError("AWS configuration not found")
    
    def get_logging_config(self) -> Dict[str, Any]:
        """
        Get logging configuration with defaults if not specified.
        
        Returns:
            Dict[str, Any]: Logging configuration with default values if not specified
        """
        try:
            return self.config['logging']
        except KeyError:
            return {
                'level': 'INFO',
                'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
                'handlers': ['console', 'file'],
                'file_path': 'logs/app.log'
            }
    
    def reload_config(self) -> None:
        """
        Reload the configuration from the file.
        
        This is useful when the configuration file has been updated and you want
        to load the new values without creating a new ConfigManager instance.
        """
        self.config = self._load_config()

    def get_target_config(self, target_name: str, section: str) -> Dict[str, Any]:
        """
        Get configuration for a target table from any section.
        
        Args:
            target_name (str): Name of the target table
            section (str): Configuration section name to look in
            
        Returns:
            Dict[str, Any]: Configuration for the specified target
            
        Raises:
            ValueError: If configuration is not found
        """
        try:
            return self.config[section][target_name]
        except KeyError:
            raise ValueError(f"Configuration not found for target: {target_name} in section: {section}")

    def get_table_config(self, table_name: str, section: str) -> Dict[str, Any]:
        """
        Get configuration for a table from any section.
        
        Args:
            table_name (str): Name of the table
            section (str): Configuration section name to look in
            
        Returns:
            Dict[str, Any]: Configuration for the specified table
            
        Raises:
            ValueError: If configuration is not found
        """
        try:
            return self.config[section][table_name]
        except KeyError:
            raise ValueError(f"Configuration not found for table: {table_name} in section: {section}")

    def get_section_config(self, section: str) -> Dict[str, Any]:
        """
        Get entire configuration for a section.
        
        Args:
            section (str): Name of the configuration section
            
        Returns:
            Dict[str, Any]: Configuration for the specified section
            
        Raises:
            ValueError: If section is not found
        """
        try:
            return self.config[section]
        except KeyError:
            raise ValueError(f"Configuration section not found: {section}")
"""
Logging configuration setup
"""

import logging
import logging.config
from pathlib import Path
import yaml


def setup_logging(config_path: str = "config/logging.yaml", default_level=logging.INFO):
    """
    Setup logging configuration
    
    Args:
        config_path: Path to logging configuration YAML file
        default_level: Default logging level if config file not found
    """
    path = Path(config_path)
    
    # Create logs directory if it doesn't exist
    logs_dir = Path("logs")
    logs_dir.mkdir(exist_ok=True)
    
    if path.exists():
        with open(path, 'r') as f:
            config = yaml.safe_load(f)
            logging.config.dictConfig(config)
    else:
        # Fallback to basic configuration
        logging.basicConfig(
            level=default_level,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.StreamHandler(),
                logging.FileHandler('logs/oracle_ebs_gemini.log')
            ]
        )
        logger = logging.getLogger(__name__)
        logger.warning(f"Logging config file not found: {config_path}, using basic configuration")

"""
Configuration settings for the PDF processing pipeline.
"""
import os
from pathlib import Path

# Base directories
BASE_DIR = Path(__file__).parent
INPUT_DIR = os.getenv('INPUT_DIR', str(BASE_DIR / 'input'))
OUTPUT_DIR = os.getenv('OUTPUT_DIR', str(BASE_DIR / 'output'))
TEMP_DIR = os.getenv('TEMP_DIR', str(BASE_DIR / 'temp'))

# Processing settings
PROCESSING_MODE = os.getenv('PROCESSING_MODE', 'basic')  # basic, advanced
MAX_FILE_SIZE_MB = int(os.getenv('MAX_FILE_SIZE_MB', 100))
SUPPORTED_FORMATS = ['.pdf']

# od-parse settings (basic configuration)
OD_PARSE_CONFIG = {
    'extract_tables': True,
    'extract_forms': False,
    'extract_images': False,
    'extract_metadata': True,
    'ocr_enabled': False,  # Keep simple for basic usage
    'table_detection': 'basic'
}

# Airflow settings
DAG_ID = 'pdf_processing_pipeline'
DAG_SCHEDULE = '@daily'  # Can be modified to @hourly, @weekly, etc.
MAX_ACTIVE_RUNS = 1
CATCHUP = False

# Output format settings
OUTPUT_FORMATS = {
    'text': '.txt',
    'tables': '.csv',
    'metadata': '.json',
    'summary': '.json'
}

# Logging settings
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'

# Ensure directories exist
def ensure_directories():
    """Create necessary directories if they don't exist."""
    for directory in [INPUT_DIR, OUTPUT_DIR, TEMP_DIR]:
        Path(directory).mkdir(parents=True, exist_ok=True)

# Initialize directories
ensure_directories()

# PDF Data Pipeline with od-parse and Airflow

This project demonstrates a data pipeline that uses the [od-parse](https://github.com/octondata/od-parse) library to parse PDF documents and process them through Apache Airflow.

## Project Overview

The pipeline performs the following steps:
1. **Ingest**: Monitors an input directory for PDF files
2. **Parse**: Uses od-parse to extract text, tables, and metadata from PDFs
3. **Transform**: Processes and structures the extracted data
4. **Load**: Outputs the processed data to a specified output directory

## Features

- **Configurable**: Easy to modify input/output paths and processing options
- **Scalable**: Built with Apache Airflow for robust orchestration
- **Simple**: Uses basic od-parse features
- **Production Ready**: Follows Airflow best practices

## Prerequisites

- Python 3.8+
- Apache Airflow 3.0+ (or 2.7+ for older versions)
- Git access to od-parse repository

**⚠️ Windows Users**: Use Docker to avoid compatibility issues. Follow the Docker setup instructions below.

## Installation

### Step 1: Set Up Virtual Environment and Install od-parse

```bash
# 1. Navigate to your main project directory
cd octondata-pdf-parser

# 2. Create a single virtual environment in the main project directory
py -m venv venv

# 3. Activate the virtual environment
# On Windows:
venv\Scripts\activate

# 4. Verify activation (you should see (venv) in your terminal)

# 5. Clone the od-parse repository
git clone https://github.com/octondata/od-parse.git
cd od-parse

# 6. Install od-parse in development mode
pip install -e .

# 7. Test installation
python -c "import od_parse; print('✅ od-parse installed successfully!')"

# 8. Return to main project directory
cd ..
```

### Step 2: Install Project Dependencies

```bash
# Navigate to this project directory
cd /path/to/octondata-pdf-parser

# Install project dependencies
pip install -r requirements.txt

# Install missing dependencies manually (if needed)
pip install pdfminer.six tabula-py opencv-python pillow pytesseract pandas numpy pdf2image
```

### Step 3: Set up Airflow with Docker

#### Docker Setup (Two-Step Process)

**Note**: Airflow setup is a two-step process:
1. **Initialization** (run once): Sets up the database and creates admin user
2. **Running Services** (run regularly): Starts the webserver and scheduler

```bash
# 1. Install Docker Desktop for Windows
# Download from: https://www.docker.com/products/docker-desktop
# Make sure Docker Desktop is running before proceeding

# 2. Navigate to project directory
cd octondata-pdf-parser

# 3. Set up environment file
# Copy .env.example to .env and modify as needed: cp .env.example .env

# 4. Initialize Airflow database (run once)
docker-compose up airflow-init

# 5. Start Airflow services (for regular use)
docker-compose up -d

# 6. Access Airflow UI at http://localhost:8080
# Default credentials: admin/admin

# To stop services:
# docker-compose down
```

## Configuration

The pipeline is configured through the included `.env` file or by modifying the `config.py` file. The `.env` file contains all necessary environment variables. The `config.py` file also automatically creates the required input, output, and temporary directories.

### Environment Variables (included in .env)

- **Airflow Configuration**: `AIRFLOW_UID`, database credentials, admin user
- **Pipeline Settings**: `INPUT_DIR`, `OUTPUT_DIR`, `PROCESSING_MODE`, `MAX_FILE_SIZE_MB`
- **od-parse Options**: Table extraction, metadata extraction, OCR settings

### Environment Variables (Optional Overrides)

You can override the default values by setting these environment variables:

```bash
export INPUT_DIR="/path/to/pdf/files"
export OUTPUT_DIR="/path/to/output"
export PROCESSING_MODE="basic"
export MAX_FILE_SIZE_MB="100"
```

## Usage

### 1. Prepare Input Directory

Place PDF files in the configured input directory (default: `./input/`)

**Note**: The `output/` directory will be automatically created when the pipeline runs (via `config.py`), but it's included in the project structure for completeness.

### 2. Access Airflow UI

Open your browser and navigate to `http://localhost:8080`

### 3. Trigger the Pipeline

1. Navigate to DAGs and find "pdf_processing_pipeline"
2. Click on the DAG name to open details
3. Click the "Play" button to trigger the DAG manually
4. Monitor the pipeline execution in the Airflow UI

### 4. Check Results

Processed results will be available in the output directory:
- **Text files**: Extracted text content from PDFs
- **CSV files**: Extracted tables in structured format
- **JSON files**: Metadata and processing information
- **Pipeline summary**: Overall execution summary

## Testing the Pipeline

### End-to-End Test (With Airflow)

1. **Complete Airflow Setup**: Follow the Docker setup instructions above
2. **Place Test PDFs**: Add PDF files to the `input/` directory
3. **Trigger Pipeline**: Use Airflow UI to trigger the DAG
4. **Monitor Execution**: Watch the pipeline run in real-time
5. **Verify Results**: Check the `output/` directory for processed files

### Test Data

For testing purposes, you can use any PDF files. The pipeline will:
- Extract text content
- Identify and extract tables
- Extract metadata
- Generate processing summaries

### Expected Output Structure

```
output/
├── sample_document_text.txt          # Extracted text
├── sample_document_table_1.csv      # Extracted tables
├── sample_document_summary.json     # Processing metadata
└── pipeline_summary_20241225_143022.json  # Overall summary
```


## Pipeline Components

### 1. PDF Ingest Operator (`PDFIngestOperator`)
- Monitors input directory for new PDF files
- Validates file format and size
- Triggers processing for each valid PDF

### 2. PDF Parser Operator (`PDFParserOperator`)
- Uses od-parse library for text extraction
- Extracts tables and metadata
- Handles parsing errors gracefully

### 3. Data Transformer Operator (`DataTransformerOperator`)
- Processes extracted text and tables
- Applies basic data cleaning
- Structures data for output

### 4. Pipeline Orchestration
- Coordinates all operators through Airflow DAG
- Manages data flow between tasks
- Generates execution summary

## Output Format

The pipeline generates the following outputs:

### Text Files
- **Format**: `.txt`
- **Content**: Clean, extracted text from PDFs
- **Naming**: `{original_filename}_text.txt`

### Table Files
- **Format**: `.csv`
- **Content**: Extracted tables in structured format
- **Naming**: `{original_filename}_table_{number}.csv`

### Metadata Files
- **Format**: `.json`
- **Content**: Processing metadata and summary
- **Naming**: `{original_filename}_summary.json`

### Pipeline Summary
- **Format**: `.json`
- **Content**: Overall pipeline execution summary
- **Naming**: `pipeline_summary_{timestamp}.json`

## Error Handling

- **Invalid PDF files**: Logged and skipped
- **Parsing errors**: Captured and reported
- **Pipeline resilience**: Continues processing other files on individual failures
- **Comprehensive logging**: All operations are logged for debugging

## Monitoring

- **Pipeline status**: Visible in Airflow UI
- **Task logs**: Available for each individual task
- **Execution metrics**: Success/failure tracking per run
- **Real-time updates**: Live status updates during execution

## Customization

### Modifying Processing Behavior

1. **Update configuration**: Modify `config.py` for basic settings
2. **Custom operators**: Extend operators in the `operators/` directory
3. **DAG configuration**: Adjust pipeline flow in `dags/pdf_pipeline.py`

### Adding New Features

1. **New operators**: Create custom operators following the existing pattern
2. **Data processing**: Extend transformation logic in `DataTransformerOperator`
3. **Output formats**: Modify output handling in individual operators

## Troubleshooting

### Common Issues

1. **od-parse import error**
   - Ensure od-parse is properly installed from source
   - Check virtual environment activation
   - Verify installation with test import

2. **Airflow connection errors**
   - Check database initialization
   - Verify Airflow configuration
   - Check port availability
   - **Windows users**: Use Docker to avoid compatibility issues

3. **Permission errors**
   - Verify directory access rights
   - Check file permissions
   - Ensure proper user permissions

4. **Docker Airflow issues**
   - Ensure Docker Desktop is running
   - Check if ports 8080 and 8081 are available
   - Verify Docker has sufficient resources allocated
   - The .env file is pre-configured and ready to use

### Debugging

1. **Check Airflow logs**: Task logs in Airflow UI
2. **Review operator logs**: Custom operator logging
3. **Verify file paths**: Check input/output directory configuration
4. **Test individual components**: Run operators independently

## Performance Considerations

- **File size limits**: Configurable maximum file size (default: 100MB)
- **Batch processing**: Processes multiple files in single pipeline run
- **Error isolation**: Individual file failures don't stop entire pipeline
- **Resource management**: Configurable retry and timeout settings

## Security Notes

- **File validation**: PDF files are validated before processing
- **Path sanitization**: Input/output paths are validated
- **Error logging**: Sensitive information is not logged
- **Access control**: Uses Airflow's built-in security features

## Alternative Deployment Options

### Cloud-Based Airflow

If you prefer not to run Airflow locally:

1. **AWS MWAA (Managed Workflows for Apache Airflow)**
   - Fully managed Airflow service
   - Integrates with AWS services
   - No local setup required

2. **Google Cloud Composer**
   - Managed Airflow service on GCP
   - Auto-scaling and monitoring
   - Easy integration with BigQuery and other GCP services

3. **Azure Data Factory**
   - Microsoft's data orchestration service
   - Can run Airflow DAGs
   - Native Azure integration

### Local Alternatives

1. **Prefect**: Modern workflow orchestration tool with better Windows support
2. **Luigi**: Lightweight workflow management
3. **Apache NiFi**: Data flow management tool

## Contributing

This is a PDF parsing pipeline project for OctonData.

## License

This project is created for PDF parsing and data pipeline purposes.

## Quick Start Summary

### For First-Time Setup:
1. **Install od-parse**: Follow Step 1 in Installation
2. **Install dependencies**: Follow Step 2 in Installation  
3. **Initialize Airflow**: `docker-compose up airflow-init`
4. **Start services**: `docker-compose up -d`
5. **Access UI**: http://localhost:8080 (admin/admin)

### For Regular Use:
1. **Start services**: `docker-compose up -d`
2. **Place PDFs**: Add files to `input/` directory
3. **Trigger pipeline**: Use Airflow UI to run the DAG
4. **Check results**: View processed files in `output/` directory

### To Stop Services:
```bash
docker-compose down
```

## Support

For technical support or questions about this implementation:
1. Check the troubleshooting section above
2. Review Airflow and od-parse documentation
3. Check operator logs for specific error messages
4. Verify configuration settings in `config.py`

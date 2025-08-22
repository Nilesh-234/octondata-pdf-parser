"""
Main Airflow DAG for PDF processing pipeline using od-parse library.

This DAG orchestrates the complete PDF processing workflow:
1. Ingest: Discover and validate PDF files
2. Parse: Extract text, tables, and metadata using od-parse
3. Transform: Clean and structure the extracted data
4. Load: Save processed results to output directory
"""
import os
import json
from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator

# Import custom operators and configuration
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'operators'))
sys.path.append('/opt/airflow')

from operators.pdf_ingest import PDFIngestOperator
from operators.pdf_parser import PDFParserOperator
from operators.data_transformer import DataTransformerOperator
from config import (
    INPUT_DIR, OUTPUT_DIR, DAG_ID, DAG_SCHEDULE, 
    MAX_ACTIVE_RUNS, CATCHUP, OD_PARSE_CONFIG
)

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create the DAG
dag = DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description='PDF processing pipeline using od-parse library',
    schedule_interval=DAG_SCHEDULE,
    max_active_runs=MAX_ACTIVE_RUNS,
    catchup=CATCHUP,
    tags=['pdf', 'od-parse', 'data-pipeline'],
)

# Define tasks
start_task = DummyOperator(
    task_id='start_pipeline',
    dag=dag,
)

# Task 1: Ingest PDF files
ingest_task = PDFIngestOperator(
    task_id='ingest_pdfs',
    input_dir=INPUT_DIR,
    max_file_size_mb=100,
    supported_formats=['.pdf'],
    dag=dag,
)

# Task 2: Parse each PDF file
def parse_pdfs(**context):
    """
    Parse all discovered PDF files using od-parse library.
    
    This function retrieves the list of valid PDF files from the ingest task
    and processes each one individually.
    """
    import sys
    import os
    from pathlib import Path
    import json
    import pandas as pd
    from datetime import datetime
    
    # Add od-parse to Python path
    od_parse_path = '/opt/airflow/od-parse'
    if od_parse_path not in sys.path:
        sys.path.insert(0, od_parse_path)
    
    # Get valid PDF files from previous task
    valid_files = context['task_instance'].xcom_pull(
        task_ids='ingest_pdfs',
        key='valid_pdf_files'
    )
    
    if not valid_files:
        print("No valid PDF files found to process")
        return []
    
    print(f"Processing {len(valid_files)} PDF files...")
    
    results = []
    for file_info in valid_files:
        try:
            print(f"Parsing file: {file_info['file_path']}")
            
            # Import and use od-parse directly
            from od_parse.parser import parse_pdf
            
            # Parse the PDF
            parsed_data = parse_pdf(file_info['file_path'])
            
            # Process the parsed data
            result = {
                'input_file': file_info['file_path'],
                'processing_timestamp': datetime.now().isoformat(),
                'extracted_text': parsed_data.get('text', ''),
                'extracted_tables': parsed_data.get('tables', []),
                'metadata': parsed_data.get('metadata', {}),
                'processing_summary': {
                    'text_length': len(parsed_data.get('text', '')),
                    'table_count': len(parsed_data.get('tables', [])),
                    'has_metadata': bool(parsed_data.get('metadata')),
                    'processing_status': 'success'
                }
            }
            
            # Create output directory for this specific PDF file
            base_filename = Path(file_info['file_path']).stem
            pdf_output_dir = Path(OUTPUT_DIR) / base_filename
            pdf_output_dir.mkdir(parents=True, exist_ok=True)
            
            # Save extracted text
            if result['extracted_text']:
                text_file_path = pdf_output_dir / "extracted_text.txt"
                with open(text_file_path, 'w', encoding='utf-8') as f:
                    f.write(result['extracted_text'])
                print(f"Saved text to: {text_file_path}")
            
            # Save extracted tables as CSV
            if result['extracted_tables']:
                for i, table in enumerate(result['extracted_tables']):
                    if table and len(table) > 0:
                        df = pd.DataFrame(table)
                        csv_file_path = pdf_output_dir / f"table_{i+1}.csv"
                        df.to_csv(csv_file_path, index=False)
                        print(f"Saved table {i+1} to: {csv_file_path}")
            
            # Save metadata and summary as JSON
            summary_file_path = pdf_output_dir / "summary.json"
            with open(summary_file_path, 'w', encoding='utf-8') as f:
                json.dump(result, f, indent=2, ensure_ascii=False)
            print(f"Saved summary to: {summary_file_path}")
            
            results.append(result)
            print(f"Successfully parsed: {file_info['file_name']}")
            
        except Exception as e:
            print(f"Error parsing {file_info['file_name']}: {str(e)}")
            # Continue with other files
            continue
    
    return results

parse_task = PythonOperator(
    task_id='parse_pdfs',
    python_callable=parse_pdfs,
    provide_context=True,
    dag=dag,
)

# Task 3: Transform extracted data
def transform_data(**context):
    """
    Transform and clean the extracted PDF data.
    
    This function retrieves the parsing results and applies data cleaning
    and transformation rules.
    """
    import json
    from pathlib import Path
    
    # Get parsing results from previous task
    parsing_results = context['task_instance'].xcom_pull(
        task_ids='parse_pdfs'
    )
    
    if not parsing_results:
        print("No parsing results found to transform")
        return []
    
    print(f"Transforming data for {len(parsing_results)} files...")
    
    transformed_results = []
    for result in parsing_results:
        try:
            # Get base filename and create PDF-specific output directory
            base_filename = Path(result['input_file']).stem
            pdf_output_dir = Path(OUTPUT_DIR) / base_filename
            pdf_output_dir.mkdir(parents=True, exist_ok=True)
            
            # Transform the data manually (simplified version)
            transformed_data = {
                'file_info': {
                    'input_file': result['input_file'],
                    'processing_timestamp': result['processing_timestamp'],
                },
                'extracted_content': {
                    'text': _clean_text(result['extracted_text']),
                    'tables': result['extracted_tables'],
                    'metadata': result['metadata']
                },
                'transformation_summary': {
                    'original_text_length': len(result['extracted_text']),
                    'cleaned_text_length': len(_clean_text(result['extracted_text'])),
                    'table_count': len(result['extracted_tables']),
                    'has_metadata': bool(result['metadata']),
                    'transformation_status': 'success'
                }
            }
            
            # Save transformed data as JSON
            transformed_json_path = pdf_output_dir / "transformed.json"
            with open(transformed_json_path, 'w', encoding='utf-8') as f:
                json.dump(transformed_data, f, indent=2, ensure_ascii=False)
            print(f"Saved transformed data to: {transformed_json_path}")
            
            # Save cleaned text separately
            if transformed_data['extracted_content']['text']:
                cleaned_text_path = pdf_output_dir / "cleaned_text.txt"
                with open(cleaned_text_path, 'w', encoding='utf-8') as f:
                    f.write(transformed_data['extracted_content']['text'])
                print(f"Saved cleaned text to: {cleaned_text_path}")
            
            transformed_results.append(transformed_data)
            print(f"Successfully transformed: {result['input_file']}")
            
        except Exception as e:
            print(f"Error transforming {result['input_file']}: {str(e)}")
            continue
    
    return transformed_results

def _clean_text(text: str) -> str:
    """
    Clean and normalize extracted text.
    """
    if not text:
        return ""
    
    import re
    
    # Remove excessive whitespace
    text = re.sub(r'\s+', ' ', text)
    
    # Remove special characters that might cause issues
    text = re.sub(r'[^\w\s\.\,\;\:\!\?\-\(\)]', '', text)
    
    # Normalize line breaks
    text = text.replace('\n', ' ').replace('\r', ' ')
    
    # Remove leading/trailing whitespace
    text = text.strip()
    
    return text

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    provide_context=True,
    dag=dag,
)

# Task 4: Generate pipeline summary
def generate_summary(**context):
    """
    Generate a summary of the entire pipeline execution.
    """
    # Get results from all previous tasks
    ingest_results = context['task_instance'].xcom_pull(
        task_ids='ingest_pdfs',
        key='valid_pdf_files'
    )
    
    parsing_results = context['task_instance'].xcom_pull(
        task_ids='parse_pdfs'
    )
    
    transform_results = context['task_instance'].xcom_pull(
        task_ids='transform_data'
    )
    
    # Create summary
    summary = {
        'pipeline_execution_time': datetime.now().isoformat(),
        'ingest_summary': {
            'total_files_discovered': len(ingest_results) if ingest_results else 0,
            'valid_files_count': len(ingest_results) if ingest_results else 0
        },
        'parsing_summary': {
            'files_processed': len(parsing_results) if parsing_results else 0,
            'successful_parses': len([r for r in (parsing_results or []) if r])
        },
        'transformation_summary': {
            'files_transformed': len(transform_results) if transform_results else 0,
            'successful_transformations': len([r for r in (transform_results or []) if r])
        },
        'pipeline_status': 'completed'
    }
    
    # Save summary to output directory
    import json
    from pathlib import Path
    
    Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
    summary_file = Path(OUTPUT_DIR) / f"pipeline_summary_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    
    with open(summary_file, 'w', encoding='utf-8') as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    
    print(f"Pipeline summary saved to: {summary_file}")
    print(f"Summary: {summary}")
    
    return summary

summary_task = PythonOperator(
    task_id='generate_summary',
    python_callable=generate_summary,
    provide_context=True,
    dag=dag,
)

end_task = DummyOperator(
    task_id='end_pipeline',
    dag=dag,
)

# Define task dependencies
start_task >> ingest_task >> parse_task >> transform_task >> summary_task >> end_task

"""
Custom Airflow operator for PDF parsing using od-parse library.
"""
import os
import json
import logging
from pathlib import Path
from typing import Dict, Any, List

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class PDFParserOperator(BaseOperator):
    """
    Custom operator to parse PDF files using od-parse library.
    
    This operator extracts text, tables, and metadata from PDF files
    and saves the results to the specified output directory.
    """
    
    @apply_defaults
    def __init__(
        self,
        input_file_path: str,
        output_dir: str,
        processing_config: Dict[str, Any] = None,
        *args, **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.input_file_path = input_file_path
        self.output_dir = output_dir
        self.processing_config = processing_config or {}
        
    def execute(self, context):
        """
        Execute the PDF parsing operation.
        
        Args:
            context: Airflow context
            
        Returns:
            Dict containing processing results and metadata
        """
        self.log.info(f"Starting PDF parsing for: {self.input_file_path}")
        
        try:
            # Import od-parse library functions
            from od_parse.parser import parse_pdf
            
            # Parse the PDF using the actual od-parse API
            self.log.info("Parsing PDF file...")
            parsed_data = parse_pdf(self.input_file_path)
            
            # Process and save results
            results = self._process_parsed_data(parsed_data)
            
            # Save results to output directory
            self._save_results(results)
            
            self.log.info(f"PDF parsing completed successfully for: {self.input_file_path}")
            return results
            
        except ImportError as e:
            error_msg = f"Failed to import od-parse library: {str(e)}"
            self.log.error(error_msg)
            raise ImportError(error_msg)
            
        except Exception as e:
            error_msg = f"PDF parsing failed for {self.input_file_path}: {str(e)}"
            self.log.error(error_msg)
            raise Exception(error_msg)
    
    def _process_parsed_data(self, parsed_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Process the parsed data and structure it for output.
        
        Args:
            parsed_data: Raw parsed data from od-parse
            
        Returns:
            Processed and structured data
        """
        self.log.info("Processing parsed data...")
        
        from datetime import datetime
        
        results = {
            'input_file': self.input_file_path,
            'processing_timestamp': datetime.now().isoformat(),
            'extracted_text': '',
            'extracted_tables': [],
            'metadata': {},
            'processing_summary': {}
        }
        
        # Extract text content
        if 'text' in parsed_data:
            results['extracted_text'] = parsed_data['text']
        
        # Extract tables
        if 'tables' in parsed_data and parsed_data['tables']:
            results['extracted_tables'] = parsed_data['tables']
        
        # Extract metadata
        if 'metadata' in parsed_data:
            results['metadata'] = parsed_data['metadata']
        
        # Create processing summary
        results['processing_summary'] = {
            'text_length': len(results['extracted_text']),
            'table_count': len(results['extracted_tables']),
            'has_metadata': bool(results['metadata']),
            'processing_status': 'success'
        }
        
        return results
    
    def _save_results(self, results: Dict[str, Any]):
        """
        Save processing results to output directory.
        
        Args:
            results: Processing results to save
        """
        self.log.info("Saving results to output directory...")
        
        # Ensure output directory exists
        Path(self.output_dir).mkdir(parents=True, exist_ok=True)
        
        # Get base filename without extension
        base_filename = Path(self.input_file_path).stem
        
        # Save extracted text
        if results['extracted_text']:
            text_file_path = Path(self.output_dir) / f"{base_filename}_text.txt"
            with open(text_file_path, 'w', encoding='utf-8') as f:
                f.write(results['extracted_text'])
            self.log.info(f"Saved text to: {text_file_path}")
        
        # Save extracted tables as CSV
        if results['extracted_tables']:
            import pandas as pd
            for i, table in enumerate(results['extracted_tables']):
                if table and len(table) > 0:
                    df = pd.DataFrame(table)
                    csv_file_path = Path(self.output_dir) / f"{base_filename}_table_{i+1}.csv"
                    df.to_csv(csv_file_path, index=False)
                    self.log.info(f"Saved table {i+1} to: {csv_file_path}")
        
        # Save metadata and summary as JSON
        summary_file_path = Path(self.output_dir) / f"{base_filename}_summary.json"
        with open(summary_file_path, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2, ensure_ascii=False)
        self.log.info(f"Saved summary to: {summary_file_path}")

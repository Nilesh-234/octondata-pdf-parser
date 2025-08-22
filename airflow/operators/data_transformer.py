"""
Custom Airflow operator for transforming and cleaning extracted PDF data.
"""
import json
import logging
import re
from pathlib import Path
from typing import Dict, Any, List

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class DataTransformerOperator(BaseOperator):
    """
    Custom operator to transform and clean extracted PDF data.
    
    This operator processes the raw extracted data from PDFs, applies
    cleaning and transformation rules, and prepares it for output.
    """
    
    @apply_defaults
    def __init__(
        self,
        input_data: Dict[str, Any],
        output_dir: str,
        cleaning_rules: Dict[str, Any] = None,
        *args, **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.input_data = input_data
        self.output_dir = output_dir
        self.cleaning_rules = cleaning_rules or {}
        
    def execute(self, context):
        """
        Execute the data transformation operation.
        
        Args:
            context: Airflow context
            
        Returns:
            Transformed and cleaned data
        """
        self.log.info("Starting data transformation...")
        
        try:
            # Transform the extracted data
            transformed_data = self._transform_data()
            
            # Apply cleaning rules
            cleaned_data = self._apply_cleaning_rules(transformed_data)
            
            # Save transformed data
            self._save_transformed_data(cleaned_data)
            
            self.log.info("Data transformation completed successfully")
            return cleaned_data
            
        except Exception as e:
            error_msg = f"Data transformation failed: {str(e)}"
            self.log.error(error_msg)
            raise Exception(error_msg)
    
    def _transform_data(self) -> Dict[str, Any]:
        """
        Transform the raw extracted data into a structured format.
        
        Returns:
            Transformed data dictionary
        """
        self.log.info("Transforming extracted data...")
        
        transformed = {
            'file_info': {
                'input_file': self.input_data.get('input_file', ''),
                'processing_timestamp': self.input_data.get('processing_timestamp', ''),
                'file_size_mb': self.input_data.get('file_size_mb', 0)
            },
            'extracted_content': {
                'text': self._clean_text(self.input_data.get('extracted_text', '')),
                'tables': self._clean_tables(self.input_data.get('extracted_tables', [])),
                'metadata': self._clean_metadata(self.input_data.get('metadata', {}))
            },
            'transformation_summary': {}
        }
        
        # Generate transformation summary
        transformed['transformation_summary'] = {
            'original_text_length': len(self.input_data.get('extracted_text', '')),
            'cleaned_text_length': len(transformed['extracted_content']['text']),
            'table_count': len(transformed['extracted_content']['tables']),
            'has_metadata': bool(transformed['extracted_content']['metadata']),
            'transformation_status': 'success'
        }
        
        return transformed
    
    def _clean_text(self, text: str) -> str:
        """
        Clean and normalize extracted text.
        
        Args:
            text: Raw extracted text
            
        Returns:
            Cleaned text
        """
        if not text:
            return ""
        
        # Remove excessive whitespace
        text = re.sub(r'\s+', ' ', text)
        
        # Remove special characters that might cause issues
        text = re.sub(r'[^\w\s\.\,\;\:\!\?\-\(\)]', '', text)
        
        # Normalize line breaks
        text = text.replace('\n', ' ').replace('\r', ' ')
        
        # Remove leading/trailing whitespace
        text = text.strip()
        
        return text
    
    def _clean_tables(self, tables: List[List[List[str]]]) -> List[List[List[str]]]:
        """
        Clean and validate extracted tables.
        
        Args:
            tables: List of extracted tables
            
        Returns:
            Cleaned tables
        """
        cleaned_tables = []
        
        for table in tables:
            if not table or not isinstance(table, list):
                continue
                
            cleaned_table = []
            for row in table:
                if not row or not isinstance(row, list):
                    continue
                    
                # Clean each cell
                cleaned_row = []
                for cell in row:
                    if cell is None:
                        cleaned_row.append("")
                    else:
                        cleaned_cell = str(cell).strip()
                        cleaned_row.append(cleaned_cell)
                
                cleaned_table.append(cleaned_row)
            
            # Only add non-empty tables
            if cleaned_table and any(any(cell for cell in row) for row in cleaned_table):
                cleaned_tables.append(cleaned_table)
        
        return cleaned_tables
    
    def _clean_metadata(self, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """
        Clean and validate metadata.
        
        Args:
            metadata: Raw metadata dictionary
            
        Returns:
            Cleaned metadata
        """
        if not metadata:
            return {}
        
        cleaned_metadata = {}
        
        for key, value in metadata.items():
            if value is not None and value != "":
                # Clean string values
                if isinstance(value, str):
                    cleaned_value = value.strip()
                    if cleaned_value:
                        cleaned_metadata[key] = cleaned_value
                else:
                    cleaned_metadata[key] = value
        
        return cleaned_metadata
    
    def _apply_cleaning_rules(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Apply custom cleaning rules if specified.
        
        Args:
            data: Data to apply cleaning rules to
            
        Returns:
            Data with cleaning rules applied
        """
        if not self.cleaning_rules:
            return data
        
        self.log.info("Applying custom cleaning rules...")
        
        # Apply text cleaning rules
        if 'text_rules' in self.cleaning_rules:
            text_rules = self.cleaning_rules['text_rules']
            
            if 'remove_patterns' in text_rules:
                for pattern in text_rules['remove_patterns']:
                    data['extracted_content']['text'] = re.sub(
                        pattern, '', data['extracted_content']['text']
                    )
        
        # Apply table cleaning rules
        if 'table_rules' in self.cleaning_rules:
            table_rules = self.cleaning_rules['table_rules']
            
            if 'min_rows' in table_rules:
                min_rows = table_rules['min_rows']
                data['extracted_content']['tables'] = [
                    table for table in data['extracted_content']['tables']
                    if len(table) >= min_rows
                ]
        
        return data
    
    def _save_transformed_data(self, transformed_data: Dict[str, Any]):
        """
        Save the transformed data to output directory.
        
        Args:
            transformed_data: Transformed data to save
        """
        self.log.info("Saving transformed data...")
        
        # Ensure output directory exists
        Path(self.output_dir).mkdir(parents=True, exist_ok=True)
        
        # Get base filename from input file
        input_file = transformed_data['file_info']['input_file']
        base_filename = Path(input_file).stem if input_file else 'transformed'
        
        # Save transformed data as JSON
        output_file = Path(self.output_dir) / f"{base_filename}_transformed.json"
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(transformed_data, f, indent=2, ensure_ascii=False)
        
        self.log.info(f"Saved transformed data to: {output_file}")
        
        # Save cleaned text separately
        if transformed_data['extracted_content']['text']:
            text_file = Path(self.output_dir) / f"{base_filename}_cleaned_text.txt"
            with open(text_file, 'w', encoding='utf-8') as f:
                f.write(transformed_data['extracted_content']['text'])
            self.log.info(f"Saved cleaned text to: {text_file}")

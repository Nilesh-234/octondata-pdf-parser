"""
Custom Airflow operator for PDF file ingestion and discovery.
"""
import os
import logging
from pathlib import Path
from typing import List, Dict, Any

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class PDFIngestOperator(BaseOperator):
    """
    Custom operator to discover and validate PDF files for processing.
    
    This operator scans the input directory for PDF files, validates them,
    and prepares them for processing by the PDF parser operator.
    """
    
    @apply_defaults
    def __init__(
        self,
        input_dir: str,
        max_file_size_mb: int = 100,
        supported_formats: List[str] = None,
        *args, **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.input_dir = input_dir
        self.max_file_size_mb = max_file_size_mb
        self.supported_formats = supported_formats or ['.pdf']
        
    def execute(self, context):
        """
        Execute the PDF ingestion operation.
        
        Args:
            context: Airflow context
            
        Returns:
            List of valid PDF files ready for processing
        """
        self.log.info(f"Starting PDF ingestion from directory: {self.input_dir}")
        
        try:
            # Discover PDF files
            pdf_files = self._discover_pdf_files()
            
            # Validate files
            valid_files = self._validate_files(pdf_files)
            
            # Log results
            self.log.info(f"Found {len(pdf_files)} PDF files, {len(valid_files)} are valid")
            
            # Store results in XCom for downstream tasks
            context['task_instance'].xcom_push(
                key='valid_pdf_files',
                value=valid_files
            )
            
            return valid_files
            
        except Exception as e:
            error_msg = f"PDF ingestion failed: {str(e)}"
            self.log.error(error_msg)
            raise Exception(error_msg)
    
    def _discover_pdf_files(self) -> List[Path]:
        """
        Discover PDF files in the input directory.
        
        Returns:
            List of Path objects for discovered PDF files
        """
        self.log.info("Discovering PDF files...")
        
        input_path = Path(self.input_dir)
        if not input_path.exists():
            raise FileNotFoundError(f"Input directory does not exist: {self.input_dir}")
        
        pdf_files = []
        for file_path in input_path.iterdir():
            if file_path.is_file() and file_path.suffix.lower() in self.supported_formats:
                pdf_files.append(file_path)
        
        self.log.info(f"Discovered {len(pdf_files)} PDF files")
        return pdf_files
    
    def _validate_files(self, pdf_files: List[Path]) -> List[Dict[str, Any]]:
        """
        Validate discovered PDF files.
        
        Args:
            pdf_files: List of PDF file paths
            
        Returns:
            List of validated file information dictionaries
        """
        self.log.info("Validating PDF files...")
        
        valid_files = []
        max_size_bytes = self.max_file_size_mb * 1024 * 1024
        
        for file_path in pdf_files:
            try:
                # Check file size
                file_size = file_path.stat().st_size
                if file_size > max_size_bytes:
                    self.log.warning(f"File {file_path.name} exceeds size limit: {file_size / (1024*1024):.2f} MB")
                    continue
                
                # Check if file is readable
                if not os.access(file_path, os.R_OK):
                    self.log.warning(f"File {file_path.name} is not readable")
                    continue
                
                # Basic PDF validation (check file header)
                if self._is_valid_pdf(file_path):
                    valid_files.append({
                        'file_path': str(file_path),
                        'file_name': file_path.name,
                        'file_size_mb': file_size / (1024 * 1024),
                        'validation_status': 'valid'
                    })
                    self.log.info(f"File {file_path.name} validated successfully")
                else:
                    self.log.warning(f"File {file_path.name} appears to be corrupted or not a valid PDF")
                    
            except Exception as e:
                self.log.warning(f"Error validating file {file_path.name}: {str(e)}")
                continue
        
        return valid_files
    
    def _is_valid_pdf(self, file_path: Path) -> bool:
        """
        Basic PDF validation by checking file header.
        
        Args:
            file_path: Path to the PDF file
            
        Returns:
            True if file appears to be a valid PDF
        """
        try:
            with open(file_path, 'rb') as f:
                header = f.read(4)
                return header == b'%PDF'
        except Exception:
            return False

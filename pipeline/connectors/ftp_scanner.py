"""
FTP directory monitoring sensor.

Polls an FTP/SFTP directory for new files and pushes
the discovered file list to Airflow XCom for downstream operators.

Maintains a metadata file in S3 to track which files have already
been processed, enabling incremental ingestion.

Pattern: FTPScanner (sensor) -> FTPToS3 (transfer) -> Extract -> Transform -> Load
"""
import json
import logging
from typing import Callable, Optional

from airflow.contrib.hooks.sftp_hook import SFTPHook
from airflow.hooks.S3_hook import S3Hook
from airflow.sensors.base_sensor_operator import BaseSensorOperator
from airflow.utils.decorators import apply_defaults


class FTPScannerSensor(BaseSensorOperator):
    """Monitor an FTP directory for new files.

    Features:
      - Tracks processed files via S3 metadata file
      - Supports regex and callable file filters
      - Pushes new file list to XCom
      - Configurable poke interval and timeout
    """

    @apply_defaults
    def __init__(
        self,
        ftp_conn_id: str,
        ftp_path: str,
        s3_conn_id: str,
        s3_bucket: str,
        metadata_key: str,
        file_filter: Optional[Callable] = None,
        regex_filter: Optional[str] = None,
        xcom_key: str = "files",
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.ftp_conn_id = ftp_conn_id
        self.ftp_path = ftp_path
        self.s3_conn_id = s3_conn_id
        self.s3_bucket = s3_bucket
        self.metadata_key = metadata_key
        self.file_filter = file_filter
        self.regex_filter = regex_filter
        self.xcom_key = xcom_key

    def poke(self, context) -> bool:
        """Check FTP for new files not yet in the processed metadata."""
        ftp_hook = SFTPHook(ftp_conn_id=self.ftp_conn_id)
        s3_hook = S3Hook(self.s3_conn_id)

        # Get list of files on FTP
        ftp_files = ftp_hook.list_directory(self.ftp_path)

        # Apply filters
        if self.file_filter:
            ftp_files = [f for f in ftp_files if self.file_filter(f)]
        if self.regex_filter:
            import re
            pattern = re.compile(self.regex_filter)
            ftp_files = [f for f in ftp_files if pattern.match(f)]

        # Load previously processed metadata from S3
        processed = set()
        try:
            content = s3_hook.read_key(self.metadata_key, self.s3_bucket)
            if content:
                processed = set(json.loads(content))
        except Exception:
            logging.info("No metadata file found, treating all files as new")

        # Find new files
        new_files = [f for f in ftp_files if f not in processed]

        if new_files:
            logging.info(f"Found {len(new_files)} new files: {new_files}")

            # Update metadata
            processed.update(new_files)
            s3_hook.load_string(
                json.dumps(list(processed)),
                self.metadata_key,
                self.s3_bucket,
                replace_key=True,
            )

            # Push to XCom for downstream operators
            context["ti"].xcom_push(key=self.xcom_key, value=new_files)
            return True

        logging.info("No new files found")
        return False

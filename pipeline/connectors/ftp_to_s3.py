"""
FTP/SFTP to S3 transfer operator.

Demonstrates transferring files from an external vendor's FTP/SFTP server
to S3 for processing. Uses buffered streaming to handle large files
without excessive memory usage.

Pattern: Vendor delivers files via SFTP -> this operator copies them to S3
-> downstream DAG tasks process them from S3.
"""
from os.path import splitext
from tempfile import NamedTemporaryFile

from airflow.contrib.hooks.sftp_hook import SFTPHook
from airflow.hooks.S3_hook import S3Hook
from airflow.utils.decorators import apply_defaults

from pipeline.operators.worker_operator import WorkerOperator


class FTPToS3Operator(WorkerOperator):
    """Copy files from FTP/SFTP to an S3 bucket.

    Supports:
      - Buffered streaming (1MB chunks) for large files
      - Worker-based partitioning for parallel transfers
      - XCom-based file list from upstream sensor
      - Optional date-based subfolder in S3
    """
    buffer_size = 1 * 1024 * 1024  # 1MB

    @apply_defaults
    def __init__(
        self,
        ftp_conn_id: str,
        ftp_path: str,
        s3_conn_id: str,
        s3_bucket: str,
        s3_path: str,
        files: list = None,
        parent_dag_name=None,
        ds_subpath=False,
        xcom_key="files",
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.ftp_conn_id = ftp_conn_id
        self.ftp_path = ftp_path.rstrip("/")
        self.s3_conn_id = s3_conn_id
        self.s3_bucket = s3_bucket
        self.s3_path = s3_path.rstrip("/")
        self.files = files
        self.parent_dag_name = parent_dag_name
        self.xcom_key = xcom_key
        self.ds_subpath = ds_subpath
        self._ftp_hook = None
        self._s3_hook = None

    @property
    def ftp_hook(self):
        if self._ftp_hook is None:
            self._ftp_hook = SFTPHook(ftp_conn_id=self.ftp_conn_id)
        return self._ftp_hook

    @property
    def s3_hook(self):
        if self._s3_hook is None:
            self._s3_hook = S3Hook(self.s3_conn_id)
        return self._s3_hook

    def execute(self, context):
        dag_id = self.parent_dag_name or self.dag_id

        items = self.get_items(
            self.files or self.xcom_pull(context, dag_id=dag_id, key=self.xcom_key)
        )
        if not items:
            self.log.info("Nothing to process")
            return

        for file in items:
            if self.ds_subpath:
                self._process_file(file, context["execution_date"], context["ds"])
            else:
                self._process_file(file, context["execution_date"])

    def _process_file(self, filename, execution_date, ds_subpath=None):
        """Download a single file from FTP and upload to S3."""
        ftp_full_path = f"{self.ftp_path}/{filename}"
        s3_key = f"{self.s3_path}/{ds_subpath + '/' if ds_subpath else ''}{filename}"

        self.log.info(f"Transferring {ftp_full_path} -> s3://{self.s3_bucket}/{s3_key}")

        with NamedTemporaryFile(suffix=splitext(filename)[1]) as tmp:
            # Stream from FTP with buffered reads
            with self.ftp_hook.get_conn().open(ftp_full_path, "rb", bufsize=self.buffer_size) as ftp_file:
                while True:
                    chunk = ftp_file.read(self.buffer_size)
                    if not chunk:
                        break
                    tmp.write(chunk)

            tmp.flush()
            tmp.seek(0)

            self.s3_hook.load_file(
                filename=tmp.name,
                key=s3_key,
                bucket_name=self.s3_bucket,
                replace=True,
            )

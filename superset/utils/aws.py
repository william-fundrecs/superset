# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
AWS utilities for Athena S3 direct-download support.

Environment variables:
  SUPERSET_REGION         — AWS region (e.g. eu-west-1)
  SUPERSET_WORKGROUP      — Athena workgroup with a pre-configured S3 output location
  SUPERSET_ATHENA_DB      — Athena database (catalog) name
  SUPERSET_S3_STAGING_DIR — S3 URI for Athena result staging
  SUPERSET_EXCEL_LAMBDA   — Lambda function name for CSV-to-XLSX conversion
  SUPERSET_S3_QUERY_DEADLINE    — Seconds before an Athena export query is stopped
                                  (default 120)
  SUPERSET_EXCEL_LAMBDA_TIMEOUT — The XLSX Lambda's configured timeout in seconds
                                  (default 900)

GUNICORN_TIMEOUT must exceed SUPERSET_S3_QUERY_DEADLINE + SUPERSET_EXCEL_LAMBDA_TIMEOUT,
otherwise the worker is killed before the Athena query can be stopped.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from datetime import datetime
from typing import Any

from superset.common.chart_data import ChartDataResultFormat
from superset.errors import ErrorLevel, SupersetError, SupersetErrorType
from superset.exceptions import SupersetErrorException
from superset.utils.json import dumps, loads

logger = logging.getLogger(__name__)

_PRESIGNED_URL_EXPIRY_SECONDS = 3600  # 1 hour
_QUERY_DEADLINE_SECONDS = int(os.environ.get("SUPERSET_S3_QUERY_DEADLINE", "120"))
_LAMBDA_TIMEOUT_SECONDS = int(os.environ.get("SUPERSET_EXCEL_LAMBDA_TIMEOUT", "900"))
_ATHENA_THROTTLE_CODES = {"TooManyRequestsException", "ThrottlingException"}

_clients: dict[str, Any] = {}
_clients_lock = threading.Lock()


class RemoteDownloadError(SupersetErrorException):
    """An S3 direct-download step failed; never fall back to an in-memory query."""

    def __init__(
        self,
        message: str,
        status: int = 502,
        error_type: SupersetErrorType = SupersetErrorType.GENERIC_BACKEND_ERROR,
    ) -> None:
        super().__init__(
            SupersetError(message=message, error_type=error_type, level=ErrorLevel.ERROR),
            status=status,
        )


class AthenaBusyError(RemoteDownloadError):
    """Athena is throttling; the caller should back off and retry."""

    def __init__(self) -> None:
        super().__init__(
            "Athena is busy, please retry shortly",
            status=429,
            error_type=SupersetErrorType.GENERIC_DB_ENGINE_ERROR,
        )


def _region() -> str:
    return (
        os.environ.get("SUPERSET_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or "eu-west-1"
    )


def _client(service: str) -> Any:
    """Return a per-process boto3 client; creation is locked as it isn't thread-safe."""
    with _clients_lock:
        if service not in _clients:
            import boto3  # pylint: disable=import-outside-toplevel
            from botocore.config import Config  # pylint: disable=import-outside-toplevel

            configs = {
                "athena": Config(
                    retries={"mode": "adaptive", "max_attempts": 5},
                    max_pool_connections=50,
                ),
                "s3": Config(max_pool_connections=50),
                # Invoke is not idempotent, so botocore must not retry on read timeout
                "lambda": Config(
                    read_timeout=_LAMBDA_TIMEOUT_SECONDS + 10,
                    retries={"max_attempts": 0},
                    max_pool_connections=50,
                ),
            }
            session = boto3.session.Session(region_name=_region())
            _clients[service] = session.client(service, config=configs[service])
        return _clients[service]


def _stop_query(query_id: str) -> None:
    try:
        _client("athena").stop_query_execution(QueryExecutionId=query_id)
        logger.warning("Stopped Athena query %s", query_id)
    except Exception:  # pylint: disable=broad-except
        logger.exception("Failed to stop Athena query %s", query_id)


def run_query_and_get_s3_url(sql: str) -> str:
    """
    Submit *sql* to Athena and return the S3 URI of the result CSV.

    The query is stopped if it does not finish within SUPERSET_S3_QUERY_DEADLINE.
    Raises RemoteDownloadError (or AthenaBusyError when throttled) on failure.
    """
    from botocore.exceptions import ClientError  # pylint: disable=import-outside-toplevel

    workgroup = os.environ.get("SUPERSET_WORKGROUP")
    database = os.environ.get("SUPERSET_ATHENA_DB")
    staging_dir = os.environ.get("SUPERSET_S3_STAGING_DIR")

    if not workgroup or not database:
        logger.error("SUPERSET_WORKGROUP and SUPERSET_ATHENA_DB must be set")
        raise RemoteDownloadError("S3 download is not configured", status=500)

    params: dict[str, Any] = {
        "QueryString": sql,
        "WorkGroup": workgroup,
        "QueryExecutionContext": {"Database": database},
    }
    if staging_dir:
        params["ResultConfiguration"] = {"OutputLocation": staging_dir}

    athena = _client("athena")
    try:
        query_id = athena.start_query_execution(**params)["QueryExecutionId"]
    except ClientError as ex:
        if ex.response.get("Error", {}).get("Code") in _ATHENA_THROTTLE_CODES:
            raise AthenaBusyError() from ex
        logger.exception("Failed to start Athena query")
        raise RemoteDownloadError(
            "Athena query could not be started",
            error_type=SupersetErrorType.GENERIC_DB_ENGINE_ERROR,
        ) from ex

    finished = False
    try:
        deadline = time.monotonic() + _QUERY_DEADLINE_SECONDS
        delay = 1.0
        while (remaining := deadline - time.monotonic()) > 0:
            execution = athena.get_query_execution(QueryExecutionId=query_id)[
                "QueryExecution"
            ]
            status = execution["Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                finished = True
                location = execution["ResultConfiguration"]["OutputLocation"]
                logger.info("Athena query %s output: %s", query_id, location)
                return location
            if state in ("FAILED", "CANCELLED"):
                finished = True
                reason = status.get("StateChangeReason", state)
                logger.error("Athena query %s %s: %s", query_id, state, reason)
                raise RemoteDownloadError(
                    f"Athena query failed: {reason}",
                    error_type=SupersetErrorType.GENERIC_DB_ENGINE_ERROR,
                )
            time.sleep(min(delay, remaining))
            delay = min(delay * 2, 2.0)

        raise RemoteDownloadError(
            f"Athena query exceeded {_QUERY_DEADLINE_SECONDS}s and was stopped",
            status=504,
            error_type=SupersetErrorType.GENERIC_DB_ENGINE_ERROR,
        )
    except ClientError as ex:
        logger.exception("Failed polling Athena query %s", query_id)
        raise RemoteDownloadError(
            "Failed to read Athena query status",
            error_type=SupersetErrorType.GENERIC_DB_ENGINE_ERROR,
        ) from ex
    finally:
        if not finished:
            _stop_query(query_id)


def generate_presigned_url(s3_uri: str, output_format: ChartDataResultFormat) -> str:
    """Generate a pre-signed download URL with a timestamped filename."""
    if not s3_uri or not s3_uri.startswith("s3://"):
        logger.error("Invalid S3 URI: %s", s3_uri)
        raise RemoteDownloadError("Invalid S3 result location")

    if not isinstance(output_format, ChartDataResultFormat):
        output_format = ChartDataResultFormat.CSV

    bucket, _, key = s3_uri[len("s3://") :].partition("/")
    timestamp = datetime.now().strftime("%Y%m%d__%H%M%S")
    filename = f"{timestamp}.{output_format.value}"

    try:
        return _client("s3").generate_presigned_url(
            "get_object",
            Params={
                "Bucket": bucket,
                "Key": key,
                "ResponseContentDisposition": f"attachment; filename={filename}",
            },
            ExpiresIn=_PRESIGNED_URL_EXPIRY_SECONDS,
        )
    except Exception as ex:  # pylint: disable=broad-except
        logger.exception("Failed to generate presigned URL for %s", s3_uri)
        raise RemoteDownloadError("Failed to generate download link") from ex


def transform_csv_to_xlsx(csv_location: str) -> str:
    """
    Invoke the XLSX Lambda to convert an Athena CSV result to XLSX,
    returning the new S3 URI. Raises RemoteDownloadError on failure.
    """
    fn = os.environ.get("SUPERSET_EXCEL_LAMBDA")
    if not fn:
        logger.error("SUPERSET_EXCEL_LAMBDA must be set for XLSX conversion")
        raise RemoteDownloadError("XLSX export is not configured", status=500)

    try:
        response = _client("lambda").invoke(
            FunctionName=fn,
            InvocationType="RequestResponse",
            Payload=dumps({"csv_location": csv_location}).encode(),
        )
        payload = loads(response["Payload"].read().decode())
    except Exception as ex:  # pylint: disable=broad-except
        logger.exception("XLSX Lambda invocation failed for %s", csv_location)
        raise RemoteDownloadError("XLSX conversion failed") from ex

    xlsx_location = payload.get("xlsx_s3_path") if isinstance(payload, dict) else None
    if response.get("FunctionError") or not xlsx_location:
        logger.error(
            "XLSX Lambda returned no file for %s: %s", csv_location, payload
        )
        raise RemoteDownloadError("XLSX conversion failed")
    return xlsx_location

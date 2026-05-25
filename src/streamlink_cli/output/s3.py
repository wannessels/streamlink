"""
S3Output — multipart-upload sink for streamlink's --record-s3 option.

Uses boto3 for S3 operations (CreateMultipartUpload / UploadPart /
CompleteMultipartUpload / AbortMultipartUpload).

Design notes: docs/cli/s3-sink-design.md
"""
from __future__ import annotations

import os
from io import BytesIO
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from streamlink.logger import getLogger
from streamlink_cli.output.abc import Output


if TYPE_CHECKING:
    from streamlink_cli.utils.formatter import Formatter


log = getLogger("streamlink.cli")

# S3 multipart: individual parts must be >= 5 MiB except the very last one.
S3_MIN_PART_SIZE = 5 * 1024 * 1024
S3_DEFAULT_PART_SIZE = 8 * 1024 * 1024


class S3UploadError(OSError):
    """Raised when an S3 API call fails."""


class S3Output(Output):
    """
    Write stream data to an S3-compatible bucket via multipart upload.

    No S3 request is issued until ``open()`` is called, which happens only
    after streamlink has received the first real bytes from the stream.  This
    means polling with ``--retry-streams`` leaves the bucket completely untouched
    while the channel is offline.

    The key is resolved from ``uri_template`` inside ``_open()``, so
    ``{begin:FORMAT}`` captures the wall-clock time of the first received byte
    rather than the invocation time.
    """

    def __init__(
        self,
        uri_template: str,
        formatter: Formatter,
        access_key: str,
        secret_key: str,
        region: str,
        endpoint: str | None = None,
        part_size: int = S3_DEFAULT_PART_SIZE,
    ):
        super().__init__()
        self._uri_template = uri_template
        self._formatter = formatter
        self._access_key = access_key
        self._secret_key = secret_key
        self._region = region
        self._endpoint = endpoint
        self._part_size = max(part_size, S3_MIN_PART_SIZE)

        # Set at open() time
        self._bucket: str = ""
        self._key: str = ""
        self._upload_id: str = ""
        self._part_etags: list[dict] = []  # [{"PartNumber": n, "ETag": etag}, ...]
        self._part_number: int = 0
        self._buffer = BytesIO()
        self._buffer_size: int = 0
        self._client = None  # boto3 S3 client, created at open()

    # ------------------------------------------------------------------
    # URI parsing
    # ------------------------------------------------------------------

    @staticmethod
    def parse_s3_uri(uri: str) -> tuple[str, str]:
        """Parse ``s3://bucket/key`` → ``(bucket, key)``."""
        parsed = urlsplit(uri)
        if parsed.scheme != "s3":
            raise ValueError(f"Expected s3:// URI, got: {uri!r}")
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        if not bucket:
            raise ValueError(f"Missing bucket in S3 URI: {uri!r}")
        return bucket, key

    # ------------------------------------------------------------------
    # Output ABC
    # ------------------------------------------------------------------

    def _open(self) -> None:
        # Deferred import: boto3 is an optional dependency only needed when
        # --record-s3 is actually used.
        try:
            import boto3
            from botocore.exceptions import BotoCoreError, ClientError
        except ImportError as exc:
            raise S3UploadError(
                "--record-s3 requires boto3. Install it with: pip install boto3",
            ) from exc

        # Resolve the URI template NOW — after open_stream() has confirmed real
        # bytes exist — so {begin:...} captures the correct wall-clock time.
        resolved_uri = self._formatter.format(self._uri_template)
        try:
            self._bucket, self._key = self.parse_s3_uri(resolved_uri)
        except ValueError as exc:
            raise S3UploadError(str(exc)) from exc

        # Build boto3 client kwargs
        client_kwargs: dict = {
            "aws_access_key_id": self._access_key,
            "aws_secret_access_key": self._secret_key,
        }
        if self._region:
            client_kwargs["region_name"] = self._region
        if self._endpoint:
            client_kwargs["endpoint_url"] = self._endpoint

        try:
            self._client = boto3.client("s3", **client_kwargs)
        except Exception as exc:
            raise S3UploadError(f"Failed to create S3 client: {exc}") from exc

        # Collect plugin metadata to attach to the object.
        # S3 metadata values must be ASCII; non-ASCII characters (e.g. emoji in
        # stream titles) are percent-encoded (UTF-8 bytes → %XX) so no information
        # is silently dropped while remaining compatible with botocore's validation.
        from urllib.parse import quote as _quote  # already in stdlib, safe to import here

        extra_args: dict = {}
        metadata: dict[str, str] = {}
        for token in ("author", "title", "category"):
            val = self._formatter._get_value(token, None, {})  # noqa: SLF001
            if val:
                raw = str(val)
                # quote() percent-encodes all non-ASCII (and control) bytes; the
                # safe="" arg means only unreserved RFC3986 chars are left as-is.
                safe_val = _quote(raw, safe=" !#$&'()*+,/:;=?@[]~-._")
                metadata[token] = safe_val
        if metadata:
            extra_args["Metadata"] = metadata

        log.info(f"Uploading stream to s3://{self._bucket}/{self._key}")
        try:
            response = self._client.create_multipart_upload(
                Bucket=self._bucket,
                Key=self._key,
                **extra_args,
            )
        except (BotoCoreError, ClientError) as exc:
            raise S3UploadError(f"CreateMultipartUpload failed: {exc}") from exc

        self._upload_id = response["UploadId"]
        log.debug(f"S3 multipart upload initiated: UploadId={self._upload_id}")

    def _write(self, data: bytes) -> None:
        self._buffer.write(data)
        self._buffer_size += len(data)
        self._flush_buffer()

    def _close(self) -> None:
        if not self._upload_id:
            return
        try:
            # Flush any remaining bytes as the final (possibly sub-5-MiB) part
            self._flush_buffer(final=True)
            self._complete()
        except Exception:
            self._abort()
            raise
        finally:
            if self._client is not None:
                self._client.close()

    # ------------------------------------------------------------------
    # Internal buffer management
    # ------------------------------------------------------------------

    def _flush_buffer(self, final: bool = False) -> None:
        """Upload buffered data as a part when threshold is reached or final=True."""
        if self._buffer_size == 0:
            return
        if not final and self._buffer_size < self._part_size:
            return

        try:
            from botocore.exceptions import BotoCoreError, ClientError
        except ImportError:
            raise S3UploadError("boto3 not available") from None

        data = self._buffer.getvalue()
        self._part_number += 1
        log.debug(f"Uploading S3 part {self._part_number} ({len(data)} bytes)")
        try:
            response = self._client.upload_part(
                Bucket=self._bucket,
                Key=self._key,
                PartNumber=self._part_number,
                UploadId=self._upload_id,
                Body=data,
            )
        except (BotoCoreError, ClientError) as exc:
            raise S3UploadError(f"UploadPart {self._part_number} failed: {exc}") from exc

        etag = response.get("ETag", "")
        if not etag:
            raise S3UploadError(f"UploadPart {self._part_number}: missing ETag in response")
        self._part_etags.append({"PartNumber": self._part_number, "ETag": etag})
        log.debug(f"S3 part {self._part_number} complete, ETag={etag}")

        self._buffer = BytesIO()
        self._buffer_size = 0

    def _complete(self) -> None:
        try:
            from botocore.exceptions import BotoCoreError, ClientError
        except ImportError:
            raise S3UploadError("boto3 not available") from None

        parts = sorted(self._part_etags, key=lambda p: p["PartNumber"])
        try:
            self._client.complete_multipart_upload(
                Bucket=self._bucket,
                Key=self._key,
                UploadId=self._upload_id,
                MultipartUpload={"Parts": parts},
            )
        except (BotoCoreError, ClientError) as exc:
            raise S3UploadError(f"CompleteMultipartUpload failed: {exc}") from exc
        log.debug("S3 multipart upload completed")

    def _abort(self) -> None:
        """AbortMultipartUpload — best-effort, never raises."""
        if not self._upload_id or self._client is None:
            return
        try:
            from botocore.exceptions import BotoCoreError, ClientError
            self._client.abort_multipart_upload(
                Bucket=self._bucket,
                Key=self._key,
                UploadId=self._upload_id,
            )
            log.debug("S3 multipart upload aborted")
        except Exception as exc:
            log.warning(f"S3 AbortMultipartUpload failed (will be reaped by bucket lifecycle rule): {exc}")

    # ------------------------------------------------------------------
    # Credential resolution (used by main.py wiring)
    # ------------------------------------------------------------------

    @classmethod
    def resolve_credentials(
        cls,
        access_key_arg: str | None,
        secret_key_arg: str | None,
        region_arg: str | None,
        endpoint_arg: str | None,
    ) -> tuple[str, str, str, str | None]:
        """
        Resolve S3 credentials from CLI args then env vars.

        Returns ``(access_key, secret_key, region, endpoint)``.
        Raises ``S3UploadError`` if required values are absent.

        Precedence (highest to lowest):
        1. CLI flag (``--s3-access-key``, ``--s3-secret-key``, ``--s3-region``,
           ``--s3-endpoint``)
        2. Standard AWS env vars (``AWS_ACCESS_KEY_ID``, ``AWS_SECRET_ACCESS_KEY``,
           ``AWS_DEFAULT_REGION`` / ``AWS_REGION``, ``AWS_ENDPOINT_URL_S3``)
        """
        access_key = access_key_arg or os.environ.get("AWS_ACCESS_KEY_ID") or ""
        secret_key = secret_key_arg or os.environ.get("AWS_SECRET_ACCESS_KEY") or ""
        region = region_arg or os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION") or ""
        endpoint = endpoint_arg or os.environ.get("AWS_ENDPOINT_URL_S3") or None

        missing = [name for name, val in [("access-key", access_key), ("secret-key", secret_key)] if not val]
        if missing:
            raise S3UploadError(
                f"--record-s3 requires S3 credentials; missing: {', '.join(f'--s3-{m}' for m in missing)}."
                " Set via CLI flags or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY env vars.",
            )
        if not region and not endpoint:
            raise S3UploadError(
                "--record-s3 requires a region (--s3-region / AWS_DEFAULT_REGION) "
                "or a full endpoint URL (--s3-endpoint / AWS_ENDPOINT_URL_S3).",
            )

        return access_key, secret_key, region, endpoint

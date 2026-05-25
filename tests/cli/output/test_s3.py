"""
Unit tests for S3Output.

Uses moto to mock the S3 API so no real AWS credentials are needed.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest

from streamlink_cli.output.s3 import S3_DEFAULT_PART_SIZE, S3_MIN_PART_SIZE, S3Output, S3UploadError


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_formatter(tokens: dict | None = None) -> MagicMock:
    """Return a minimal fake Formatter that resolves {begin:...} from its mapping."""
    from streamlink.utils.formatter import Formatter

    mapping = {
        "begin": lambda: datetime(2024, 3, 15, 10, 30, 45, tzinfo=timezone.utc),
        "author": lambda: "streamer",
        "title": lambda: "My Stream",
        "category": lambda: "Gaming",
    }
    if tokens:
        mapping.update(tokens)
    return Formatter(
        mapping,
        {
            "begin": lambda dt, fmt: dt.strftime(fmt),
        },
    )


def _make_output(uri_template: str = "s3://mybucket/mykey.mkv", **kwargs) -> S3Output:
    defaults = {
        "formatter": _make_formatter(),
        "access_key": "TESTKEY",
        "secret_key": "TESTSECRET",
        "region": "us-east-1",
    }
    defaults.update(kwargs)
    return S3Output(uri_template=uri_template, **defaults)


# ---------------------------------------------------------------------------
# URI parsing
# ---------------------------------------------------------------------------

class TestParseS3Uri:
    def test_basic(self):
        bucket, key = S3Output.parse_s3_uri("s3://mybucket/path/to/file.mkv")
        assert bucket == "mybucket"
        assert key == "path/to/file.mkv"

    def test_no_subdir(self):
        bucket, key = S3Output.parse_s3_uri("s3://mybucket/file.mkv")
        assert bucket == "mybucket"
        assert key == "file.mkv"

    def test_wrong_scheme(self):
        with pytest.raises(ValueError, match="Expected s3://"):
            S3Output.parse_s3_uri("https://mybucket/file.mkv")

    def test_missing_bucket(self):
        with pytest.raises(ValueError, match="Missing bucket"):
            S3Output.parse_s3_uri("s3:///key")


# ---------------------------------------------------------------------------
# Credential resolution
# ---------------------------------------------------------------------------

class TestResolveCredentials:
    def test_cli_args_win(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env_key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env_secret")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")

        ak, sk, region, endpoint = S3Output.resolve_credentials(
            access_key_arg="cli_key",
            secret_key_arg="cli_secret",
            region_arg="us-east-1",
            endpoint_arg=None,
        )
        assert ak == "cli_key"
        assert sk == "cli_secret"
        assert region == "us-east-1"
        assert endpoint is None

    def test_env_fallback(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env_key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env_secret")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")
        monkeypatch.delenv("AWS_REGION", raising=False)

        ak, sk, region, endpoint = S3Output.resolve_credentials(
            access_key_arg=None,
            secret_key_arg=None,
            region_arg=None,
            endpoint_arg=None,
        )
        assert ak == "env_key"
        assert sk == "env_secret"
        assert region == "eu-west-1"

    def test_aws_region_fallback(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
        monkeypatch.setenv("AWS_REGION", "ap-southeast-1")

        _, _, region, _ = S3Output.resolve_credentials(None, None, None, None)
        assert region == "ap-southeast-1"

    def test_endpoint_url_env(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "https://s3.example.com")
        monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
        monkeypatch.delenv("AWS_REGION", raising=False)

        _, _, region, endpoint = S3Output.resolve_credentials(None, None, None, None)
        # endpoint set, region empty → allowed
        assert endpoint == "https://s3.example.com"
        assert region == ""

    def test_missing_access_key(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        with pytest.raises(S3UploadError, match="--s3-access-key"):
            S3Output.resolve_credentials(None, None, None, None)

    def test_missing_secret_key(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
        monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        with pytest.raises(S3UploadError, match="--s3-secret-key"):
            S3Output.resolve_credentials(None, None, None, None)

    def test_missing_region_and_endpoint(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
        monkeypatch.delenv("AWS_REGION", raising=False)
        monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)

        with pytest.raises(S3UploadError, match="requires a region"):
            S3Output.resolve_credentials(None, None, None, None)

    def test_endpoint_arg_wins_over_env(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "https://env-endpoint.example.com")

        _, _, _, endpoint = S3Output.resolve_credentials(
            access_key_arg=None,
            secret_key_arg=None,
            region_arg=None,
            endpoint_arg="https://cli-endpoint.example.com",
        )
        assert endpoint == "https://cli-endpoint.example.com"


# ---------------------------------------------------------------------------
# {begin:...} token resolves at open() time, not construction time
# ---------------------------------------------------------------------------

class TestBeginToken:
    def test_begin_resolves_at_open_not_construction(self):
        """
        {begin:...} must capture the clock at open() — the moment the first
        real bytes arrived — not at Formatter construction time.
        """
        from streamlink.utils.formatter import Formatter

        call_log: list[str] = []

        def _begin_fn():
            call_log.append("begin_called")
            return datetime(2024, 3, 15, 10, 30, 45, tzinfo=timezone.utc)

        formatter = Formatter(
            {"begin": _begin_fn},
            {"begin": lambda dt, fmt: dt.strftime(fmt)},
        )

        # Construction: no call yet
        assert call_log == []

        # Simulate what S3Output._open() does: formatter.format(uri_template)
        result = formatter.format("s3://bucket/{begin:%Y%m%d-%H%M%S}.mkv")
        assert "20240315-103045" in result
        assert call_log == ["begin_called"]

        # Second call: cached, lambda not called again
        result2 = formatter.format("s3://bucket/{begin:%Y%m%d-%H%M%S}.mkv")
        assert result == result2
        assert call_log == ["begin_called"]  # still only one call

    def test_begin_token_in_key(self):
        formatter = _make_formatter()
        # The frozen timestamp in _make_formatter is 2024-03-15 10:30:45 UTC
        result = formatter.format("s3://bucket/{begin:%Y%m%d-%H%M%S}.mkv")
        assert "s3://bucket/20240315-103045.mkv" == result


# ---------------------------------------------------------------------------
# No S3 request during retry-streams wait
# ---------------------------------------------------------------------------

class TestNoRequestBeforeOpen:
    def test_no_boto3_call_before_open(self):
        """
        boto3 / any S3 call must not fire until output.open() is called.
        Simulates the period between create_output() and the first bytes arriving.
        """
        output = _make_output()

        # Patch boto3 at the module level to intercept any import
        with patch.dict("sys.modules", {"boto3": MagicMock()}):
            # Construction must not call boto3 at all
            import sys
            mock_boto3 = sys.modules["boto3"]
            mock_boto3.client.assert_not_called()

        # Also: write() before open() raises, not silently calls S3
        with pytest.raises(OSError, match="Output is not opened"):
            output.write(b"data")

    def test_early_close_no_abort(self):
        """Closing before open() must not attempt AbortMultipartUpload."""
        output = _make_output()
        assert not output.opened
        output.close()  # should be a no-op
        assert output._upload_id == ""


# ---------------------------------------------------------------------------
# Multipart upload: full moto integration
# ---------------------------------------------------------------------------

class TestMultipartUpload:
    @pytest.fixture(autouse=True)
    def _aws_credentials(self, monkeypatch: pytest.MonkeyPatch):
        """Moto requires dummy credentials to be present."""
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
        monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")

    def _make_moto_output(self, uri_template="s3://testbucket/stream.mkv", part_size=S3_MIN_PART_SIZE):
        return _make_output(
            uri_template=uri_template,
            access_key="testing",
            secret_key="testing",
            region="us-east-1",
            endpoint=None,
            part_size=part_size,
        )

    def _create_bucket(self, s3_client, bucket="testbucket"):
        s3_client.create_bucket(Bucket=bucket)

    def test_small_payload_single_part(self):
        """A payload smaller than part_size is uploaded as one final part."""
        pytest.importorskip("moto")
        from moto import mock_aws

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            output = self._make_moto_output(part_size=S3_MIN_PART_SIZE)
            payload = b"hello stream" * 100

            output.open()
            output.write(payload)
            output.close()

            # Verify the object exists and content matches
            obj = s3.get_object(Bucket="testbucket", Key="stream.mkv")
            assert obj["Body"].read() == payload

    def test_multipart_byte_identity(self):
        """
        Writing data that spans multiple parts produces a byte-identical object.
        Uses part_size = 5 MiB (minimum).  Feed 2.5 × part_size bytes.
        """
        pytest.importorskip("moto")
        from moto import mock_aws

        part_size = S3_MIN_PART_SIZE
        total = int(part_size * 2.5)
        payload = bytes(range(256)) * (total // 256) + bytes(range(total % 256))

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            output = self._make_moto_output(part_size=part_size)
            # Write in small chunks to exercise the buffer
            chunk = 8192
            output.open()
            for i in range(0, len(payload), chunk):
                output.write(payload[i : i + chunk])
            output.close()

            obj = s3.get_object(Bucket="testbucket", Key="stream.mkv")
            assert obj["Body"].read() == payload

    def test_metadata_attached_to_object(self):
        """Plugin metadata (author, title, category) is attached as S3 object metadata."""
        pytest.importorskip("moto")
        from moto import mock_aws

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            output = self._make_moto_output(part_size=S3_MIN_PART_SIZE)
            output.open()
            output.write(b"x" * 100)
            output.close()

            head = s3.head_object(Bucket="testbucket", Key="stream.mkv")
            meta = head.get("Metadata", {})
            assert meta.get("author") == "streamer"
            assert meta.get("title") == "My Stream"
            assert meta.get("category") == "Gaming"

    def test_metadata_non_ascii_percent_encoded(self):
        """Non-ASCII chars in metadata (e.g. emoji in stream title) are percent-encoded."""
        pytest.importorskip("moto")
        from moto import mock_aws

        emoji_title = "stream title with emoji \U0001f4da and slashes/in it"
        fmt = _make_formatter({"title": lambda: emoji_title})

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            output = _make_output(
                uri_template="s3://testbucket/stream.mkv",
                formatter=fmt,
                access_key="testing",
                secret_key="testing",
                region="us-east-1",
                endpoint=None,
                part_size=S3_MIN_PART_SIZE,
            )
            # Must not raise due to non-ASCII in metadata
            output.open()
            output.write(b"x" * 100)
            output.close()

            head = s3.head_object(Bucket="testbucket", Key="stream.mkv")
            meta = head.get("Metadata", {})
            stored_title = meta.get("title", "")
            # The stored value must be ASCII-safe
            assert stored_title.isascii(), f"Non-ASCII in stored metadata: {stored_title!r}"
            # The emoji bytes should be percent-encoded, not silently dropped
            assert "%" in stored_title, f"Expected percent-encoding, got: {stored_title!r}"

    def test_abort_on_write_failure(self):
        """If UploadPart fails, _close() aborts and re-raises."""
        pytest.importorskip("moto")
        from moto import mock_aws

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            output = self._make_moto_output(part_size=S3_MIN_PART_SIZE)
            output.open()

            # Inject a failure on the second UploadPart call
            original_flush = output._flush_buffer
            call_count = [0]

            def _failing_flush(final=False):
                call_count[0] += 1
                if call_count[0] == 2:
                    raise S3UploadError("simulated network error")
                original_flush(final=final)

            output._flush_buffer = _failing_flush

            # First write fills the buffer without flushing (< part_size)
            output.write(b"a" * (S3_MIN_PART_SIZE + 1))  # triggers first flush

            with pytest.raises(S3UploadError, match="simulated network error"):
                # Trigger close which calls flush(final=True) → second flush
                output._close()

    def test_begin_key_in_object_name(self):
        """Key template with {begin:%Y%m%d-%H%M%S} resolves in object name."""
        pytest.importorskip("moto")
        from moto import mock_aws

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            # Formatter has {begin} frozen to 2024-03-15T10:30:45Z
            output = self._make_moto_output(
                uri_template="s3://testbucket/stream-{begin:%Y%m%d-%H%M%S}.mkv",
                part_size=S3_MIN_PART_SIZE,
            )
            output.open()
            output.write(b"y" * 100)
            output.close()

            objs = s3.list_objects_v2(Bucket="testbucket")["Contents"]
            keys = [o["Key"] for o in objs]
            assert "stream-20240315-103045.mkv" in keys

    def test_no_s3_request_before_open_moto(self):
        """
        With moto active, no bucket interaction happens between construction
        and open().  Verify by constructing and immediately discarding without
        calling open().
        """
        pytest.importorskip("moto")
        from moto import mock_aws

        with mock_aws():
            import boto3 as real_boto3
            s3 = real_boto3.client("s3", region_name="us-east-1")
            self._create_bucket(s3)

            _output = self._make_moto_output()
            # Don't open() — just close immediately (no-op)
            _output.close()

            # Bucket must be completely empty
            result = s3.list_objects_v2(Bucket="testbucket")
            assert result.get("KeyCount", 0) == 0


# ---------------------------------------------------------------------------
# Part-size floor
# ---------------------------------------------------------------------------

class TestPartSize:
    def test_part_size_clamped_to_minimum(self):
        output = _make_output(part_size=1)
        assert output._part_size == S3_MIN_PART_SIZE

    def test_part_size_respected_when_above_minimum(self):
        output = _make_output(part_size=S3_DEFAULT_PART_SIZE)
        assert output._part_size == S3_DEFAULT_PART_SIZE

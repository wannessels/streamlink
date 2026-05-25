"""
Integration tests for create_output() with --record-s3.

These tests verify the CLI wiring: arg parsing → create_output() → S3Output
instance with correct parameters, plus the mutual-exclusion error paths.
"""
from __future__ import annotations

from unittest.mock import Mock

import pytest

from streamlink_cli.exceptions import StreamlinkCLIError
from streamlink_cli.main import (
    Formatter,
    build_parser,
    create_output,
    setup_args,
)
from streamlink_cli.output.s3 import S3Output


@pytest.fixture(autouse=True)
def argv(argv: list):
    parser = build_parser()
    setup_args(parser)
    return argv


@pytest.fixture()
def formatter():
    return Formatter({"author": lambda: "bob"})


@pytest.fixture(autouse=True)
def _clear_env(monkeypatch: pytest.MonkeyPatch):
    """Remove ambient AWS env vars so tests are hermetic."""
    for key in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_DEFAULT_REGION",
        "AWS_REGION",
        "AWS_ENDPOINT_URL_S3",
    ):
        monkeypatch.delenv(key, raising=False)


# ---------------------------------------------------------------------------
# Successful construction
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("argv", "expected_endpoint", "expected_region"),
    [
        pytest.param(
            [
                "--record-s3=s3://mybucket/stream.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-region=us-east-1",
            ],
            None,
            "us-east-1",
            id="basic-aws",
        ),
        pytest.param(
            [
                "--record-s3=s3://mybucket/stream.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-endpoint=https://s3.example.com",
                "--s3-region=eu-west-1",
            ],
            "https://s3.example.com",
            "eu-west-1",
            id="custom-endpoint",
        ),
    ],
    indirect=["argv"],
)
def test_s3_output_created(
    formatter: Formatter,
    argv: list,
    expected_endpoint: str | None,
    expected_region: str,
):
    output = create_output(formatter)
    assert isinstance(output, S3Output)
    assert output._uri_template == "s3://mybucket/stream.mkv"
    assert output._access_key == "AK"
    assert output._secret_key == "SK"
    assert output._region == expected_region
    assert output._endpoint == expected_endpoint


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(
            [
                "--record-s3=s3://b/k.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-region=us-east-1",
                "--s3-part-size=10485760",
            ],
            id="custom-part-size",
        ),
    ],
    indirect=["argv"],
)
def test_s3_custom_part_size(formatter: Formatter, argv: list):
    output = create_output(formatter)
    assert isinstance(output, S3Output)
    assert output._part_size == 10 * 1024 * 1024


# ---------------------------------------------------------------------------
# Credential resolution from env vars
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(
            ["--record-s3=s3://b/k.mkv"],
            id="creds-from-env",
        ),
    ],
    indirect=["argv"],
)
def test_s3_credentials_from_env(
    monkeypatch: pytest.MonkeyPatch,
    formatter: Formatter,
    argv: list,
):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env_ak")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env_sk")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")

    output = create_output(formatter)
    assert isinstance(output, S3Output)
    assert output._access_key == "env_ak"
    assert output._secret_key == "env_sk"
    assert output._region == "eu-west-1"


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(
            [
                "--record-s3=s3://b/k.mkv",
                "--s3-access-key=cli_ak",
                "--s3-secret-key=cli_sk",
                "--s3-region=us-east-1",
            ],
            id="cli-beats-env",
        ),
    ],
    indirect=["argv"],
)
def test_s3_cli_credentials_beat_env(
    monkeypatch: pytest.MonkeyPatch,
    formatter: Formatter,
    argv: list,
):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env_ak")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env_sk")

    output = create_output(formatter)
    assert isinstance(output, S3Output)
    assert output._access_key == "cli_ak"
    assert output._secret_key == "cli_sk"


# ---------------------------------------------------------------------------
# Missing credentials → StreamlinkCLIError at create_output time
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("argv", "match"),
    [
        pytest.param(
            ["--record-s3=s3://b/k.mkv", "--s3-secret-key=SK", "--s3-region=us-east-1"],
            "--s3-access-key",
            id="missing-access-key",
        ),
        pytest.param(
            ["--record-s3=s3://b/k.mkv", "--s3-access-key=AK", "--s3-region=us-east-1"],
            "--s3-secret-key",
            id="missing-secret-key",
        ),
        pytest.param(
            ["--record-s3=s3://b/k.mkv", "--s3-access-key=AK", "--s3-secret-key=SK"],
            "requires a region",
            id="missing-region-and-endpoint",
        ),
    ],
    indirect=["argv"],
)
def test_s3_missing_credentials(formatter: Formatter, argv: list, match: str):
    with pytest.raises(StreamlinkCLIError, match=match):
        create_output(formatter)


# ---------------------------------------------------------------------------
# Mutual exclusion
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("argv", "errmsg"),
    [
        pytest.param(
            [
                "--record-s3=s3://b/k.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-region=us-east-1",
                "--output=foo.mkv",
            ],
            "incompatible with -o/--output",
            id="record-s3-and-output",
        ),
        pytest.param(
            [
                "--record-s3=s3://b/k.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-region=us-east-1",
                "--stdout",
            ],
            "incompatible with -O/--stdout",
            id="record-s3-and-stdout",
        ),
        pytest.param(
            [
                "--record-s3=s3://b/k.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-region=us-east-1",
                "--record=foo.mkv",
            ],
            "incompatible with -r/--record",
            id="record-s3-and-record",
        ),
    ],
    indirect=["argv"],
)
def test_s3_incompatible_options(formatter: Formatter, argv: list, errmsg: str):
    with pytest.raises(StreamlinkCLIError, match=errmsg):
        create_output(formatter)


# ---------------------------------------------------------------------------
# --record-s3 with a configured player: S3 wins, player is silently skipped
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(
            [
                "--record-s3=s3://b/k.mkv",
                "--s3-access-key=AK",
                "--s3-secret-key=SK",
                "--s3-region=us-east-1",
                "--player=/usr/bin/mpv",
            ],
            id="record-s3-with-player",
        ),
    ],
    indirect=["argv"],
)
def test_s3_player_is_silently_skipped(formatter: Formatter, argv: list):
    """--record-s3 takes priority; a configured --player must not raise an error."""
    output = create_output(formatter)
    assert isinstance(output, S3Output)

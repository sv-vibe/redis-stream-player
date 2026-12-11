"""Tests for tools (Converter, Truncator, Info)."""

import pytest
from pydantic import ValidationError

from boomrdbox.io import RecordReader
from boomrdbox.models import (
    ConvertConf,
    InfoConf,
    MessageID,
    TruncateConf,
)
from boomrdbox.tools import Converter, Info, Truncator


class TestConverter:
    def test_convert_to_parquet(self, sample_msgpack, tmp_path):
        output = tmp_path / "output.parquet"
        conf = ConvertConf(
            input=str(sample_msgpack),
            output=str(output),
            format="parquet",
        )
        Converter(conf).run()
        assert output.exists()
        assert output.stat().st_size > 0

    def test_convert_to_csv(self, sample_msgpack, tmp_path):
        output = tmp_path / "output.csv"
        conf = ConvertConf(
            input=str(sample_msgpack),
            output=str(output),
            format="csv",
        )
        Converter(conf).run()
        assert output.exists()
        content = output.read_text()
        assert "stream_name" in content
        assert "sensor:imu" in content

    def test_convert_empty_file(self, tmp_path):
        input_file = tmp_path / "empty.msgpack"
        input_file.touch()
        output = tmp_path / "output.parquet"
        conf = ConvertConf(input=str(input_file), output=str(output))
        Converter(conf).run()
        assert not output.exists()

    def test_invalid_format(self, sample_msgpack, tmp_path):
        with pytest.raises(ValidationError):
            ConvertConf(
                input=str(sample_msgpack),
                output=str(tmp_path / "out.json"),
                format="json",
            )


class TestTruncator:
    def test_truncate_by_range(self, sample_msgpack, tmp_path):
        output = tmp_path / "truncated.msgpack"
        conf = TruncateConf(
            input=str(sample_msgpack),
            output=str(output),
            from_id="1709312000100-0",
            to_id="1709312000300-0",
        )
        Truncator(conf).run()

        records = list(RecordReader(output))
        assert len(records) == 3
        assert records[0].message_id == MessageID(1709312000100, 0)
        assert records[-1].message_id == MessageID(1709312000300, 0)

    def test_truncate_from_only(self, sample_msgpack, tmp_path):
        output = tmp_path / "truncated.msgpack"
        conf = TruncateConf(
            input=str(sample_msgpack),
            output=str(output),
            from_id="1709312000300-0",
        )
        Truncator(conf).run()

        records = list(RecordReader(output))
        assert len(records) == 2

    def test_truncate_to_only(self, sample_msgpack, tmp_path):
        output = tmp_path / "truncated.msgpack"
        conf = TruncateConf(
            input=str(sample_msgpack),
            output=str(output),
            to_id="1709312000100-0",
        )
        Truncator(conf).run()

        records = list(RecordReader(output))
        assert len(records) == 2

    def test_auto_start(self, sample_msgpack, tmp_path):
        output = tmp_path / "truncated.msgpack"
        conf = TruncateConf(
            input=str(sample_msgpack),
            output=str(output),
            auto_start=True,
        )
        Truncator(conf).run()

        records = list(RecordReader(output))
        # Auto-start: latest first msg across streams
        # imu@0, gps@100, camera@300 → auto_start = 300
        assert all(r.message_id >= MessageID(1709312000300, 0) for r in records)

    def test_invalid_range(self, sample_msgpack, tmp_path):
        conf = TruncateConf(
            input=str(sample_msgpack),
            output=str(tmp_path / "out.msgpack"),
            from_id="1709312000300-0",
            to_id="1709312000100-0",
        )
        with pytest.raises(ValueError, match=r"from_id.*> to_id"):
            Truncator(conf).run()

    def test_empty_file(self, tmp_path):
        input_file = tmp_path / "empty.msgpack"
        input_file.touch()
        output = tmp_path / "out.msgpack"
        conf = TruncateConf(input=str(input_file), output=str(output))
        Truncator(conf).run()
        assert list(RecordReader(output)) == []


class TestInfo:
    def test_info_output(self, sample_msgpack, capsys):
        conf = InfoConf(input=str(sample_msgpack))
        Info(conf).run()

        captured = capsys.readouterr()
        assert "sensor:imu" in captured.out
        assert "sensor:gps" in captured.out
        assert "sensor:camera" in captured.out
        assert "Messages:" in captured.out

    def test_info_empty_file(self, tmp_path, capsys):
        fpath = tmp_path / "empty.msgpack"
        fpath.touch()
        conf = InfoConf(input=str(fpath))
        Info(conf).run()

        captured = capsys.readouterr()
        assert "No records found" in captured.out


def test_truncate_rejects_all_existing_destinations(sample_msgpack, tmp_path):
    original = sample_msgpack.read_bytes()
    out = tmp_path / "out.msgpack"
    conf = TruncateConf(input=str(sample_msgpack), output=str(out), from_id="1709312000300-0")
    Truncator(conf).run()
    selection = out.read_bytes()
    with pytest.raises(FileExistsError):
        Truncator(conf).run()
    assert out.read_bytes() == selection
    alias = tmp_path / "alias.msgpack"
    alias.hardlink_to(sample_msgpack)
    for dest in (sample_msgpack, alias):
        with pytest.raises(FileExistsError):
            Truncator(TruncateConf(input=str(sample_msgpack), output=str(dest))).run()
    assert sample_msgpack.read_bytes() == original


@pytest.mark.parametrize("fmt", ["parquet", "csv"])
def test_export_colliding_fields(fmt, tmp_path):
    from pyarrow import csv, parquet

    from boomrdbox.io import RecordWriter
    from boomrdbox.models import StreamRecord

    source = tmp_path / "source.msgpack"
    names = ["message_id", "stream_name", "timestamp_ms", "payload.message_id"]
    with RecordWriter(source) as writer:
        for i in range(3):
            writer.write(StreamRecord("source", MessageID(i + 1), {key: f"{key}-{i}" for key in names}))
    dest = tmp_path / f"output.{fmt}"
    Converter(ConvertConf(input=str(source), output=str(dest), format=fmt)).run()
    table = parquet.read_table(dest) if fmt == "parquet" else csv.read_csv(dest)
    rows = table.to_pylist()
    assert len(rows) == 3
    for i, row in enumerate(rows):
        assert row["message_id"] == f"{i + 1}-0"
        assert row["stream_name"] == "source"
        assert row["timestamp_ms"] == i + 1
        assert row["payload.message_id"] == f"payload.message_id-{i}"
        assert row["payload.payload.message_id"] == f"message_id-{i}"
        assert row["payload.stream_name"] == f"stream_name-{i}"
        assert row["payload.timestamp_ms"] == f"timestamp_ms-{i}"

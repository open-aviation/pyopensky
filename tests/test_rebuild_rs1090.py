"""Offline checks for decoding iterators with the standard-library batched."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import pandas as pd
from pyopensky.decoders.rs1090 import Rs1090Decoder


@pytest.mark.parametrize("count", [1, 5001])
def test_rs1090_batches_decoded_iterator(
    count: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    frames = pd.DataFrame({"rawmsg": ["example"], "mintime": [1000.0]})
    decode = Mock(
        return_value=iter(
            {"timestamp": 1000.0 + i, "latitude": 50.0} for i in range(count)
        )
    )
    monkeypatch.setitem(sys.modules, "rs1090", SimpleNamespace(decode=decode))
    result = Rs1090Decoder().decode_position(frames)
    assert len(result) == count
    assert result.latitude.eq(50).all()
    assert (
        result.timestamp.tolist()
        == pd.date_range(
            "1970-01-01 00:16:40Z", periods=count, freq="s"
        ).tolist()
    )
    decode.assert_called_once()


def test_native_rs1090_decoder_keeps_capture_times() -> None:
    # The distribution is versioned, but the module has no __version__.
    pytest.importorskip("rs1090")
    frames = pd.DataFrame(
        {
            "rawmsg": [
                "8D484164602B33D825DF33A49786",
                "8D484164602B275037D32FB795B8",
            ],
            "mintime": [1000.0, 1001.0],
        }
    )
    result = Rs1090Decoder().decode_position(frames)
    assert len(result) == 2
    assert (
        result.timestamp.tolist()
        == pd.to_datetime(frames.mintime, unit="s", utc=True).tolist()
    )
    assert result.latitude.iloc[-1] == pytest.approx(47.766, abs=1e-3)
    assert result.longitude.iloc[-1] == pytest.approx(8.423, abs=1e-3)

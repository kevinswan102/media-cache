"""Share classes: our lists say BRK-B, the exchange file says BRK.B."""
import gzip
import json
import struct
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import iex_hist_daily_cache as cache  # noqa: E402


def test_a_share_class_is_found_and_saved_under_our_name(tmp_path, monkeypatch):
    messages = [b"BRK.B   ", b"MU      ", b"XXXX    "]

    def decode_message(_protocol, _kind, raw):
        return {"type": "trade_report", "symbol": raw[-8:], "price": 500.0, "size": 10,
                "timestamp": datetime(2026, 12, 24, 16, 0, tzinfo=timezone.utc)}
    module = types.ModuleType("iex_parser.messages")
    module.decode_message = decode_message
    monkeypatch.setitem(sys.modules, "iex_parser", types.ModuleType("iex_parser"))
    monkeypatch.setitem(sys.modules, "iex_parser.messages", module)
    body = b"".join(struct.pack("<H", 18) + b"T" + b"\0" * 9 + m for m in messages)
    packet = struct.pack("<BxHIIHHqqq", 1, 0, 0, 0, len(body), len(messages), 0, 0, 0) + body
    monkeypatch.setattr(cache, "_iter_pcap_frames", lambda *a: [packet])
    monkeypatch.setattr(cache, "_udp_payload", lambda frame: frame)
    (tmp_path / "f.gz").write_bytes(gzip.compress(b"\0" * 64))
    (tmp_path / "s.json").write_text(json.dumps(["BRK-B", "MU"]))
    cache._parse_fifo_stream(str(tmp_path / "f.gz"), str(tmp_path / "s.json"), str(tmp_path / "o.json"), "tops")
    assert set(json.loads((tmp_path / "o.json").read_text())) == {"BRK-B", "MU"}

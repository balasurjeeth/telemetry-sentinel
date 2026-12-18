from app.framing import FrameParser, encode_frame


def test_parser_buffers_fragmented_frames() -> None:
    frame = encode_frame(b'{"value":2.4}')
    parser = FrameParser()

    assert parser.feed(frame[:3]) == []
    assert parser.feed(frame[3:8]) == []
    assert parser.feed(frame[8:]) == [b'{"value":2.4}']


def test_parser_skips_corrupt_frame_and_recovers_to_next_frame() -> None:
    corrupt = bytearray(encode_frame(b"bad"))
    corrupt[-1] ^= 0xFF
    valid = encode_frame(b"good")
    parser = FrameParser()

    assert parser.feed(bytes(corrupt) + valid) == [b"good"]
    assert parser.malformed_frames == 1


def test_parser_discards_oversized_length_and_resynchronizes() -> None:
    parser = FrameParser(max_frame_size=4)
    oversized_header = b"\xAA\x55\x00\x05"

    assert parser.feed(oversized_header + encode_frame(b"ok")) == [b"ok"]
    assert parser.malformed_frames == 1

"""Length-prefixed CRC-16 framing for byte-stream telemetry transports."""

MAGIC = b"\xAA\x55"
HEADER_SIZE = len(MAGIC) + 2
TRAILER_SIZE = 2


def crc16(data: bytes, initial: int = 0xFFFF) -> int:
    """Return CRC-16/CCITT-FALSE for data."""
    crc = initial
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
    return crc


def encode_frame(payload: bytes) -> bytes:
    if len(payload) > 0xFFFF:
        raise ValueError("payload is too large for the 16-bit frame length")
    length = len(payload).to_bytes(2, "big")
    checksum = crc16(length + payload).to_bytes(2, "big")
    return MAGIC + length + payload + checksum


class FrameParser:
    """Incrementally parse frames from arbitrary serial or socket chunks."""

    def __init__(self, max_frame_size: int = 4096) -> None:
        if max_frame_size < 0 or max_frame_size > 0xFFFF:
            raise ValueError("max_frame_size must be between 0 and 65535")
        self.max_frame_size = max_frame_size
        self._max_buffer_size = HEADER_SIZE + max_frame_size + TRAILER_SIZE
        self._buffer = bytearray()
        self.malformed_frames = 0
        self.discarded_bytes = 0

    def feed(self, data: bytes) -> list[bytes]:
        frames: list[bytes] = []
        offset = 0
        while offset < len(data):
            frames.extend(self._consume())
            available = self._max_buffer_size - len(self._buffer)
            if available <= 0:
                self.malformed_frames += 1
                self._discard(1)
                continue
            end = min(offset + available, len(data))
            self._buffer.extend(data[offset:end])
            offset = end
        frames.extend(self._consume())
        return frames

    def _consume(self) -> list[bytes]:
        frames: list[bytes] = []
        while True:
            start = self._buffer.find(MAGIC)
            if start < 0:
                keep = 1 if self._buffer.endswith(MAGIC[:1]) else 0
                self._discard(len(self._buffer) - keep)
                return frames
            if start:
                self._discard(start)
            if len(self._buffer) < HEADER_SIZE:
                return frames

            payload_length = int.from_bytes(self._buffer[2:4], "big")
            if payload_length > self.max_frame_size:
                self.malformed_frames += 1
                self._discard(1)
                continue

            frame_size = HEADER_SIZE + payload_length + TRAILER_SIZE
            if len(self._buffer) < frame_size:
                return frames

            payload_end = HEADER_SIZE + payload_length
            expected_crc = int.from_bytes(self._buffer[payload_end:frame_size], "big")
            if crc16(bytes(self._buffer[2:payload_end])) != expected_crc:
                self.malformed_frames += 1
                self._discard(1)
                continue

            frames.append(bytes(self._buffer[HEADER_SIZE:payload_end]))
            del self._buffer[:frame_size]

    def _discard(self, count: int) -> None:
        if count:
            del self._buffer[:count]
            self.discarded_bytes += count

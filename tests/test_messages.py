import binascii
import struct
import unittest

from src import protocol as p

DIGEST_A = bytes(31) + b"\x01"
DIGEST_B = bytes(31) + b"\x02"


def msg(kind, task=0, worker=0, attempt=0, payload=b"", fid=0, index=0, count=1):
    return p.Message(kind, task, worker, attempt, payload, fid, index, count)


def examples():
    return {
        "WORKER_JOIN": msg(p.WORKER_JOIN),
        "JOIN_ACK": msg(p.JOIN_ACK, worker=1),
        "HEARTBEAT": msg(p.HEARTBEAT, 25, 1, 1, p.pack_heartbeat(25, 4096)),
        "TASK_DISPATCH": msg(p.TASK_DISPATCH, 25, 1, 1, p.pack_dispatch(10000, 59999, 7)),
        "ACK_DISPATCH": msg(p.ACK_DISPATCH, 25, 1, 1),
        "TASK_RESULT": msg(p.TASK_RESULT, 25, 1, 1, p.pack_result(p.STATUS_OK, [(10001, DIGEST_A)])),
        "ACK_RESULT": msg(p.ACK_RESULT, 25, 1, 1, p.pack_ack_result(p.ACK_ACCEPTED)),
        "FRAGMENT_NACK": msg(p.FRAGMENT_NACK, 25, 1, 1, p.pack_nack([1, 2]), fid=3),
    }


def check(message):
    sender = p.FROM_HUB if message.message_type in p.FROM_HUB else p.FROM_WORKER
    return p.validate(message, sender)


class MessageTypeTests(unittest.TestCase):
    def test_codes_match_the_design(self):
        self.assertEqual(
            [p.WORKER_JOIN, p.HEARTBEAT, p.TASK_DISPATCH, p.ACK_DISPATCH,
             p.TASK_RESULT, p.ACK_RESULT, p.FRAGMENT_NACK, p.JOIN_ACK],
            [1, 2, 3, 4, 5, 6, 7, 8],
        )

    def test_every_type_survives_the_wire(self):
        for name, message in examples().items():
            with self.subTest(name):
                self.assertEqual(check(p.decode(p.encode(message))), message)

    def test_each_type_has_one_direction(self):
        self.assertEqual(p.FROM_WORKER, (p.WORKER_JOIN, p.HEARTBEAT, p.ACK_DISPATCH, p.TASK_RESULT))
        self.assertEqual(p.FROM_HUB, (p.TASK_DISPATCH, p.ACK_RESULT, p.FRAGMENT_NACK, p.JOIN_ACK))

    def test_a_message_from_the_wrong_side_is_rejected(self):
        for name, message in examples().items():
            wrong = p.FROM_WORKER if message.message_type in p.FROM_HUB else p.FROM_HUB
            with self.subTest(name), self.assertRaisesRegex(p.ProtocolError, "direction"):
                p.validate(message, wrong)

    def test_dispatch_bytes_are_laid_out_as_specified(self):
        payload = (10000).to_bytes(8, "big") + (59999).to_bytes(8, "big") + (7).to_bytes(4, "big")
        head = lambda crc: bytes.fromhex("01 03 00000019 0001 0001") + crc + bytes.fromhex("0014 0000 0000 0001")
        crc = binascii.crc32(head(bytes(4)) + payload).to_bytes(4, "big")
        self.assertEqual(p.encode(examples()["TASK_DISPATCH"]), head(crc) + payload)


class PayloadTests(unittest.TestCase):
    def test_payloads_decode_to_the_original_values(self):
        self.assertEqual(p.unpack_heartbeat(p.pack_heartbeat(25, 4096)), (25, 4096))
        self.assertEqual(p.unpack_dispatch(p.pack_dispatch(1, 50, 9)), (1, 50, 9))
        entries = [(10001, DIGEST_A), (10002, DIGEST_B)]
        self.assertEqual(p.unpack_result(p.pack_result(p.STATUS_OK, entries), 2), (p.STATUS_OK, entries))
        self.assertEqual(p.unpack_result(p.pack_result(p.STATUS_ERROR, [])), (p.STATUS_ERROR, []))
        self.assertEqual(p.unpack_ack_result(p.pack_ack_result(p.ACK_DUPLICATE)), p.ACK_DUPLICATE)
        self.assertEqual(p.unpack_nack(p.pack_nack([0, 2])), [0, 2])

    def test_result_sizes(self):
        entries = [(i, i.to_bytes(32, "big")) for i in range(32)]
        self.assertEqual(len(p.pack_result(p.STATUS_OK, entries[:1])), 42)
        self.assertEqual(len(p.pack_result(p.STATUS_OK, entries)), 1282)

    def test_a_successful_result_has_exactly_k_entries(self):
        self.assertEqual(p.TOP_K, 32)
        entries = [(i, i.to_bytes(32, "big")) for i in range(32)]
        p.unpack_result(p.pack_result(p.STATUS_OK, entries))
        with self.assertRaisesRegex(p.ProtocolError, "K"):
            p.unpack_result(p.pack_result(p.STATUS_OK, entries[:31]))
        p.unpack_result(p.pack_result(p.STATUS_OK, entries[:1]), 1)
        p.unpack_result(p.pack_result(p.STATUS_ERROR, []))

    def test_bad_values_are_refused_when_packing(self):
        cases = {
            "range reversed": lambda: p.pack_dispatch(5, 4, 1),
            "sequence zero": lambda: p.pack_dispatch(1, 2, 0),
            "number too big": lambda: p.pack_dispatch(0, 2**64, 1),
            "ok without entries": lambda: p.pack_result(p.STATUS_OK, []),
            "error with entries": lambda: p.pack_result(p.STATUS_ERROR, [(1, DIGEST_A)]),
            "unknown status": lambda: p.pack_result(2, []),
            "short digest": lambda: p.pack_result(p.STATUS_OK, [(1, b"x")]),
            "unsorted": lambda: p.pack_result(p.STATUS_OK, [(2, DIGEST_B), (1, DIGEST_A)]),
            "repeated number": lambda: p.pack_result(p.STATUS_OK, [(1, DIGEST_A), (1, DIGEST_B)]),
            "unknown ack code": lambda: p.pack_ack_result(3),
            "empty nack": lambda: p.pack_nack([]),
            "repeated index": lambda: p.pack_nack([1, 1]),
            "equal digests, wrong number order": lambda: p.pack_result(p.STATUS_OK, [(2, DIGEST_A), (1, DIGEST_A)]),
            "heartbeat value too big": lambda: p.pack_heartbeat(2**32, 0),
            "unknown status with entries": lambda: p.pack_result(2, [(1, DIGEST_A)]),
            "result number too big": lambda: p.pack_result(p.STATUS_OK, [(2**64, DIGEST_A)]),
            "payload too big for one packet": lambda: p.encode(msg(p.TASK_RESULT, 1, 1, 1, bytes(491))),
        }
        for name, call in cases.items():
            with self.subTest(name), self.assertRaises(p.ProtocolError):
                call()

    def test_bad_bytes_are_refused_when_unpacking(self):
        good = p.pack_result(p.STATUS_OK, [(1, DIGEST_A)])
        cases = {
            "short heartbeat": lambda: p.unpack_heartbeat(b"\x00" * 7),
            "old 16-byte dispatch": lambda: p.unpack_dispatch(b"\x00" * 16),
            "dispatch sequence zero": lambda: p.unpack_dispatch(struct.pack("!QQI", 1, 2, 0)),
            "truncated result": lambda: p.unpack_result(good[:-1], 1),
            "count too high": lambda: p.unpack_result(b"\x00\x02" + good[2:], 1),
            "empty result": lambda: p.unpack_result(b""),
            "ack code 9": lambda: p.unpack_ack_result(b"\x09"),
            "nack length": lambda: p.unpack_nack(b"\x02\x00\x01"),
            "empty nack payload": lambda: p.unpack_nack(b""),
        }
        for name, call in cases.items():
            with self.subTest(name), self.assertRaises(p.ProtocolError):
                call()


class ValidationTests(unittest.TestCase):
    def test_wrong_header_or_payload_is_rejected(self):
        dispatch = p.pack_dispatch(1, 2, 1)
        cases = {
            "unknown type": msg(9),
            "task message without a worker": msg(p.ACK_DISPATCH, 1, 0, 1),
            "busy heartbeat without attempt": msg(p.HEARTBEAT, 2, 1, 0, p.pack_heartbeat(2, 0)),
            "ack dispatch with payload": msg(p.ACK_DISPATCH, 1, 1, 1, b"x"),
            "join with a task": msg(p.WORKER_JOIN, task=1),
            "nack with a fragment index": msg(p.FRAGMENT_NACK, 1, 1, 1, p.pack_nack([0]), fid=1, index=1, count=2),
            "join with a worker id": msg(p.WORKER_JOIN, worker=1),
            "join with payload": msg(p.WORKER_JOIN, payload=b"x"),
            "join ack without id": msg(p.JOIN_ACK),
            "dispatch without task": msg(p.TASK_DISPATCH, 0, 1, 1, dispatch),
            "dispatch attempt zero": msg(p.TASK_DISPATCH, 1, 1, 0, dispatch),
            "dispatch fragmented": msg(p.TASK_DISPATCH, 1, 1, 1, dispatch, fid=1, count=2),
            "heartbeat for another task": msg(p.HEARTBEAT, 2, 1, 1, p.pack_heartbeat(3, 0)),
            "idle heartbeat with progress": msg(p.HEARTBEAT, 0, 1, 0, p.pack_heartbeat(0, 5)),
            "ack result without code": msg(p.ACK_RESULT, 1, 1, 1),
            "nack without fragment id": msg(p.FRAGMENT_NACK, 1, 1, 1, p.pack_nack([0])),
            "result with stray fragment id": msg(p.TASK_RESULT, 1, 1, 1, b"x", fid=4),
            "fragment without id": msg(p.TASK_RESULT, 1, 1, 1, b"x", index=1, count=2),
            "short non-final fragment": msg(p.TASK_RESULT, 1, 1, 1, b"x", fid=1, count=2),
            "oversize final fragment": msg(p.TASK_RESULT, 1, 1, 1, bytes(491), fid=1, index=1, count=2),
            "empty final fragment": msg(p.TASK_RESULT, 1, 1, 1, b"", fid=1, index=1, count=2),
        }
        for name, message in cases.items():
            with self.subTest(name), self.assertRaises(p.ProtocolError):
                check(message)

    def test_an_unknown_type_is_named_in_the_error(self):
        with self.assertRaisesRegex(p.ProtocolError, "unknown message type"):
            p.validate(msg(9), p.FROM_WORKER)

    def test_valid_idle_heartbeat_and_fragments_pass(self):
        check(msg(p.HEARTBEAT, 0, 1, 0, p.pack_heartbeat(0, 0)))
        check(msg(p.TASK_RESULT, 1, 1, 1, bytes(490), fid=1, index=0, count=3))
        check(msg(p.TASK_RESULT, 1, 1, 1, bytes(302), fid=1, index=2, count=3))

    def test_bad_result_content_is_left_for_the_hub_to_reject(self):
        check(msg(p.TASK_RESULT, 1, 1, 1, b"garbage"))

    def test_a_flipped_bit_is_rejected(self):
        packet = p.encode(examples()["TASK_DISPATCH"])
        for position in (2, 10, len(packet) - 1):
            damaged = bytearray(packet)
            damaged[position] ^= 1
            with self.subTest(position=position), self.assertRaisesRegex(p.ProtocolError, "CRC"):
                p.decode(bytes(damaged))

    def test_a_cut_packet_is_rejected(self):
        packet = p.encode(examples()["TASK_DISPATCH"])
        with self.assertRaisesRegex(p.ProtocolError, "shorter"):
            p.decode(packet[:21])
        with self.assertRaisesRegex(p.ProtocolError, "length"):
            p.decode(packet[:-1])

    def test_oversize_datagram_is_rejected(self):
        payload = bytes(491)
        head = lambda crc: struct.pack(p.HEADER_FORMAT, 1, p.TASK_RESULT, 1, 1, 1, crc, 491, 0, 0, 1)
        packet = head(binascii.crc32(head(0) + payload)) + payload
        with self.assertRaisesRegex(p.ProtocolError, "512"):
            p.decode(packet)

    def test_out_of_range_header_field_raises_protocol_error(self):
        with self.assertRaises(p.ProtocolError):
            p.encode(msg(p.JOIN_ACK, worker=70000))

    def test_message_defaults_to_no_attempt(self):
        check(p.Message(p.WORKER_JOIN))

    def test_fragment_count_is_limited_to_the_largest_possible_result(self):
        self.assertEqual(p.MAX_FRAGMENTS, 21)
        check(msg(p.TASK_RESULT, 1, 1, 1, bytes(490), fid=1, count=21))
        with self.assertRaises(p.ProtocolError):
            check(msg(p.TASK_RESULT, 1, 1, 1, bytes(490), fid=1, count=22))

    def test_nack_cannot_exceed_the_fragment_limit(self):
        largest = p.pack_nack(list(range(21)))
        p.encode(msg(p.FRAGMENT_NACK, 1, 1, 1, largest, fid=1))
        for indexes in (list(range(22)), [21]):
            with self.subTest(indexes=len(indexes)), self.assertRaises(p.ProtocolError):
                p.pack_nack(indexes)

    def test_other_versions_and_bad_fragment_positions_are_rejected(self):
        def packet(version, index, count):
            head = lambda crc: struct.pack(p.HEADER_FORMAT, version, 1, 0, 0, 0, crc, 0, 0, index, count)
            return head(binascii.crc32(head(0)))

        p.decode(packet(1, 0, 1))
        for bad, reason in (((2, 0, 1), "version"), ((0, 0, 1), "version"),
                            ((1, 1, 1), "fragment"), ((1, 0, 0), "fragment")):
            with self.subTest(bad), self.assertRaisesRegex(p.ProtocolError, reason):
                p.decode(packet(*bad))


if __name__ == "__main__":
    unittest.main()

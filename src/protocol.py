import binascii
import struct

HEADER_FORMAT = "!BBIHHIHHHH"
HEADER = struct.Struct(HEADER_FORMAT)
HEADER_SIZE = HEADER.size
MAX_PACKET_SIZE = 512
MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER_SIZE
VERSION = 1

WORKER_JOIN = 1
HEARTBEAT = 2
TASK_DISPATCH = 3
ACK_DISPATCH = 4
TASK_RESULT = 5
ACK_RESULT = 6
FRAGMENT_NACK = 7
JOIN_ACK = 8

FROM_WORKER = (WORKER_JOIN, HEARTBEAT, ACK_DISPATCH, TASK_RESULT)
FROM_HUB = (TASK_DISPATCH, ACK_RESULT, FRAGMENT_NACK, JOIN_ACK)

TOP_K = 32

STATUS_OK = 0
STATUS_ERROR = 1

ACK_ACCEPTED = 0
ACK_DUPLICATE = 1
ACK_REJECTED = 2

HEARTBEAT_LAYOUT = struct.Struct("!II")
DISPATCH_LAYOUT = struct.Struct("!QQI")
ENTRY_LAYOUT = struct.Struct("!Q32s")
INDEX_LAYOUT = struct.Struct("!H")

DIGEST_SIZE = 32
MAX_ENTRIES = 255
MAX_FRAGMENTS = 21


class ProtocolError(ValueError):
    pass


class Message:
    def __init__(self, message_type, task_id=0, worker_id=0, attempt=0, payload=b"",
                 fragment_id=0, fragment_index=0, fragment_count=1):
        self.message_type = message_type
        self.task_id = task_id
        self.worker_id = worker_id
        self.attempt = attempt
        self.payload = payload
        self.fragment_id = fragment_id
        self.fragment_index = fragment_index
        self.fragment_count = fragment_count

    def __eq__(self, other):
        if not isinstance(other, Message):
            return False
        return self.__dict__ == other.__dict__


def pack_header(message, checksum):
    try:
        return HEADER.pack(VERSION,
                           message.message_type,
                           message.task_id,
                           message.worker_id,
                           message.attempt,
                           checksum,
                           len(message.payload),
                           message.fragment_id,
                           message.fragment_index,
                           message.fragment_count)
    except struct.error as error:
        raise ProtocolError("header value out of range: " + str(error))


def compute_checksum(message):
    header = pack_header(message, 0)
    return binascii.crc32(header + message.payload)


def encode(message):
    if len(message.payload) > MAX_PAYLOAD_SIZE:
        raise ProtocolError("payload exceeds " + str(MAX_PAYLOAD_SIZE) + " bytes")
    checksum = compute_checksum(message)
    return pack_header(message, checksum) + message.payload


def decode(packet):
    if len(packet) < HEADER_SIZE:
        raise ProtocolError("packet is shorter than the fixed header")
    if len(packet) > MAX_PACKET_SIZE:
        raise ProtocolError("packet exceeds " + str(MAX_PACKET_SIZE) + " bytes")

    (version, message_type, task_id, worker_id, attempt, checksum, payload_length,
     fragment_id, fragment_index, fragment_count) = HEADER.unpack(packet[:HEADER_SIZE])
    payload = packet[HEADER_SIZE:]

    if version != VERSION:
        raise ProtocolError("unsupported protocol version: " + str(version))
    if payload_length != len(payload):
        raise ProtocolError("payload length does not match packet length")
    if fragment_index >= fragment_count:
        raise ProtocolError("invalid fragment fields")

    message = Message(message_type, task_id, worker_id, attempt, payload,
                      fragment_id, fragment_index, fragment_count)

    if checksum != compute_checksum(message):
        raise ProtocolError("CRC-32 checksum mismatch")
    return message


def pack_heartbeat(active_task_id, progress):
    try:
        return HEARTBEAT_LAYOUT.pack(active_task_id, progress)
    except struct.error as error:
        raise ProtocolError("heartbeat value out of range: " + str(error))


def unpack_heartbeat(payload):
    if len(payload) != HEARTBEAT_LAYOUT.size:
        raise ProtocolError("HEARTBEAT payload must be 8 bytes")
    return HEARTBEAT_LAYOUT.unpack(payload)


def check_dispatch(start, end, assign_seq):
    if start > end:
        raise ProtocolError("range start is after its end")
    if assign_seq == 0:
        raise ProtocolError("Assign_Seq must not be 0")


def pack_dispatch(start, end, assign_seq):
    check_dispatch(start, end, assign_seq)
    try:
        return DISPATCH_LAYOUT.pack(start, end, assign_seq)
    except struct.error as error:
        raise ProtocolError("dispatch value out of range: " + str(error))


def unpack_dispatch(payload):
    if len(payload) != DISPATCH_LAYOUT.size:
        raise ProtocolError("TASK_DISPATCH payload must be 20 bytes")
    start, end, assign_seq = DISPATCH_LAYOUT.unpack(payload)
    check_dispatch(start, end, assign_seq)
    return start, end, assign_seq


def check_result(status, entries):
    if status == STATUS_ERROR:
        if len(entries) != 0:
            raise ProtocolError("an error result carries no entries")
        return
    if status != STATUS_OK:
        raise ProtocolError("unknown result status")
    if len(entries) < 1 or len(entries) > MAX_ENTRIES:
        raise ProtocolError("a result needs 1 to 255 entries")

    seen_numbers = []
    previous_digest = None
    previous_number = None
    for number, digest in entries:
        if len(digest) != DIGEST_SIZE:
            raise ProtocolError("digest must be 32 bytes")
        if number in seen_numbers:
            raise ProtocolError("result numbers must be distinct")
        seen_numbers.append(number)

        if previous_digest is not None:
            if digest < previous_digest:
                raise ProtocolError("entries must be sorted by digest")
            if digest == previous_digest and number < previous_number:
                raise ProtocolError("equal digests must be sorted by number")
        previous_digest = digest
        previous_number = number


def pack_result(status, entries):
    check_result(status, entries)
    payload = bytes([status, len(entries)])
    for number, digest in entries:
        try:
            payload = payload + ENTRY_LAYOUT.pack(number, digest)
        except struct.error as error:
            raise ProtocolError("result number out of range: " + str(error))
    return payload


def unpack_result(payload, k=TOP_K):
    if len(payload) < 2:
        raise ProtocolError("result payload is too short")
    status = payload[0]
    count = payload[1]
    if len(payload) != 2 + count * ENTRY_LAYOUT.size:
        raise ProtocolError("result length does not match its count")

    entries = []
    offset = 2
    while offset < len(payload):
        number, digest = ENTRY_LAYOUT.unpack(payload[offset:offset + ENTRY_LAYOUT.size])
        entries.append((number, digest))
        offset = offset + ENTRY_LAYOUT.size
    check_result(status, entries)
    if status == STATUS_OK and len(entries) != k:
        raise ProtocolError("a result must carry exactly K = " + str(k) + " entries")
    return status, entries


def check_ack_code(code):
    if code not in (ACK_ACCEPTED, ACK_DUPLICATE, ACK_REJECTED):
        raise ProtocolError("unknown ACK_RESULT code")


def pack_ack_result(code):
    check_ack_code(code)
    return bytes([code])


def unpack_ack_result(payload):
    if len(payload) != 1:
        raise ProtocolError("ACK_RESULT payload must be 1 byte")
    code = payload[0]
    check_ack_code(code)
    return code


def check_missing_indexes(indexes):
    if len(indexes) < 1 or len(indexes) > MAX_FRAGMENTS:
        raise ProtocolError("a NACK lists 1 to " + str(MAX_FRAGMENTS) + " indexes")
    seen_indexes = []
    for index in indexes:
        if index < 0 or index >= MAX_FRAGMENTS:
            raise ProtocolError("NACK index out of range")
        if index in seen_indexes:
            raise ProtocolError("NACK indexes must be distinct")
        seen_indexes.append(index)


def pack_nack(indexes):
    check_missing_indexes(indexes)
    payload = bytes([len(indexes)])
    for index in indexes:
        payload = payload + INDEX_LAYOUT.pack(index)
    return payload


def unpack_nack(payload):
    if len(payload) < 1:
        raise ProtocolError("NACK payload is empty")
    count = payload[0]
    if len(payload) != 1 + count * INDEX_LAYOUT.size:
        raise ProtocolError("NACK length does not match its count")

    indexes = []
    offset = 1
    while offset < len(payload):
        index = INDEX_LAYOUT.unpack(payload[offset:offset + INDEX_LAYOUT.size])[0]
        indexes.append(index)
        offset = offset + INDEX_LAYOUT.size
    check_missing_indexes(indexes)
    return indexes


def check_fragment_fields(message):
    if message.message_type == FRAGMENT_NACK:
        if message.fragment_id == 0:
            raise ProtocolError("a NACK needs the Fragment_ID of the result")
        if message.fragment_index != 0 or message.fragment_count != 1:
            raise ProtocolError("invalid NACK fragment fields")

    elif message.message_type == TASK_RESULT and message.fragment_count > 1:
        if message.fragment_id == 0:
            raise ProtocolError("a fragment needs a Fragment_ID")
        if message.fragment_count > MAX_FRAGMENTS:
            raise ProtocolError("too many fragments")
        if len(message.payload) > MAX_PAYLOAD_SIZE:
            raise ProtocolError("fragment is too large")
        if message.fragment_index == message.fragment_count - 1:
            if len(message.payload) == 0:
                raise ProtocolError("the final fragment is empty")
        elif len(message.payload) != MAX_PAYLOAD_SIZE:
            raise ProtocolError("a non-final fragment must be full")

    else:
        if message.fragment_id != 0 or message.fragment_index != 0 or message.fragment_count != 1:
            raise ProtocolError("unexpected fragment fields")


def check_join(message):
    if message.task_id != 0 or message.attempt != 0:
        raise ProtocolError("join messages carry no task")
    if message.message_type == WORKER_JOIN and message.worker_id != 0:
        raise ProtocolError("WORKER_JOIN must have Worker_ID 0")
    if message.message_type == JOIN_ACK and message.worker_id == 0:
        raise ProtocolError("JOIN_ACK must assign a Worker_ID")
    if len(message.payload) != 0:
        raise ProtocolError("join messages have no payload")


def check_heartbeat(message):
    active_task_id, progress = unpack_heartbeat(message.payload)
    if active_task_id != message.task_id:
        raise ProtocolError("heartbeat task does not match its header")
    if message.task_id == 0:
        if message.attempt != 0 or progress != 0:
            raise ProtocolError("an idle heartbeat has no attempt or progress")
    elif message.attempt == 0:
        raise ProtocolError("a busy heartbeat needs an attempt number")


def check_task_message(message):
    if message.task_id == 0 or message.attempt == 0:
        raise ProtocolError("Task_ID and Attempt_Num must not be 0")

    if message.message_type == TASK_DISPATCH:
        unpack_dispatch(message.payload)
    elif message.message_type == ACK_DISPATCH:
        if len(message.payload) != 0:
            raise ProtocolError("ACK_DISPATCH has no payload")
    elif message.message_type == ACK_RESULT:
        unpack_ack_result(message.payload)
    elif message.message_type == FRAGMENT_NACK:
        unpack_nack(message.payload)


def validate(message, allowed_types):
    if message.message_type < WORKER_JOIN or message.message_type > JOIN_ACK:
        raise ProtocolError("unknown message type: " + str(message.message_type))
    if message.message_type not in allowed_types:
        raise ProtocolError("wrong direction for message type " + str(message.message_type))
    check_fragment_fields(message)

    if message.message_type == WORKER_JOIN or message.message_type == JOIN_ACK:
        check_join(message)
        return message

    if message.worker_id == 0:
        raise ProtocolError("Worker_ID must not be 0")

    if message.message_type == HEARTBEAT:
        check_heartbeat(message)
    else:
        check_task_message(message)
    return message

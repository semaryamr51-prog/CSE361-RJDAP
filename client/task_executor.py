"""Execute RJDAP task operations."""

import hashlib
from protocol.messages import OP_HASH_SCAN, OP_SUM_RANGE

UINT64_MAX = (1 << 64) - 1


class TaskExecutionError(ValueError):
    """A dispatched task is malformed or unsupported by this worker."""


def execute_task(fields: dict) -> int:
    """Execute a decoded TASK_DISPATCH payload and return an unsigned 64-bit result.

    SUM_RANGE: inclusive arithmetic sum arg1 .. arg2.
    HASH_SCAN: number of integers in [arg1, arg2] whose SHA-256(str(n))
               first four bytes, interpreted as uint32 big-endian, are < arg3.
    """
    try:
        operation = fields["op"]
        start = fields["arg1"]
        end = fields["arg2"]
        threshold = fields["arg3"]
    except KeyError as exc:
        raise TaskExecutionError(f"missing field: {exc.args[0]}") from exc

    if not all(isinstance(x, int) for x in (operation, start, end, threshold)):
        raise TaskExecutionError("all task fields must be integers")
    if not (0 <= start <= UINT64_MAX and 0 <= end <= UINT64_MAX):
        raise TaskExecutionError("task range arguments must fit unsigned 64-bit")
    if start > end:
        raise TaskExecutionError("arg1 must not be greater than arg2")

    if operation == OP_SUM_RANGE:
        # O(1): avoids doing billions of additions for a wide numeric range.
        count = end - start + 1
        value = count * (start + end) // 2
    elif operation == OP_HASH_SCAN:
        if not 0 <= threshold <= (1 << 32):
            raise TaskExecutionError("HASH_SCAN threshold must be within 0..2^32")
        value = 0
        for number in range(start, end + 1):
            digest = hashlib.sha256(str(number).encode("ascii")).digest()
            prefix = int.from_bytes(digest[:4], "big")
            if prefix < threshold:
                value += 1
    else:
        raise TaskExecutionError(f"unsupported task operation: {operation}")

    if not 0 <= value <= UINT64_MAX:
        raise TaskExecutionError("result does not fit TASK_RESULT unsigned 64-bit value")
    return value

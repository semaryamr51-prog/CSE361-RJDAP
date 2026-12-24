import hashlib
from protocol.messages import OP_HASH_SCAN, OP_SUM_RANGE

UINT64_MAX = (1 << 64) - 1


class TaskExecutionError(ValueError):
    pass


def execute_task(fields: dict, *, on_start=None) -> int:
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
        if on_start is not None:
            on_start()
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
            if number == start and on_start is not None:
                on_start()
    else:
        raise TaskExecutionError(f"unsupported task operation: {operation}")

    if not 0 <= value <= UINT64_MAX:
        raise TaskExecutionError("result does not fit TASK_RESULT unsigned 64-bit value")
    return value

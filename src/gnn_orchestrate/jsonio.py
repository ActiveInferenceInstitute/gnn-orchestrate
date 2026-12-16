"""Strict JSON input for workflow, model, provider, inbox and journal boundaries."""

import hashlib
import json
import math


def finite(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite JSON number")
    return number


def unique(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f"duplicate JSON field {name!r}")
        result[name] = value
    return result


def loads(data):
    return json.loads(
        data, parse_float=finite, parse_constant=finite, object_pairs_hook=unique
    )


def check_keys(value):
    """Require JSON object names before json.dumps silently converts Python keys."""
    pending = [value]
    seen = set()
    while pending:
        item = pending.pop()
        if not isinstance(item, (dict, list, tuple)) or id(item) in seen:
            continue
        seen.add(id(item))
        if isinstance(item, dict):
            if any(not isinstance(name, str) for name in item):
                raise ValueError("JSON object keys must be strings")
            pending.extend(item.values())
        else:
            pending.extend(item)


def encode(value):
    check_keys(value)
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()

"""Strict JSON input for workflow, model, provider, inbox and journal boundaries."""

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

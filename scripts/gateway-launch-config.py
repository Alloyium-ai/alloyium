#!/usr/bin/env python3
"""Read the reviewed gateway launch membership for shell and Python consumers."""
import json
import os
import pathlib
import re


def gateway_launch_ids():
    source = pathlib.Path(os.environ.get('GATEWAY_LAUNCH_CONFIG_FILE') or
                          pathlib.Path(__file__).resolve().parents[1] / 'config/gateway-launch.dev.json')
    data = json.loads(source.read_text())
    if not isinstance(data, dict) or set(data) != {'schema', 'subject_patterns'} or data['schema'] != 'a2a.gateway-launch.v1':
        raise ValueError('gateway_launch_config_invalid')
    ids = data['subject_patterns']
    if not isinstance(ids, list) or not ids or any(
        not isinstance(value, str) or len(value) > 256 or
        not re.fullmatch(r'codex-gw(?:-[a-z0-9][a-z0-9-]*)?', value)
        for value in ids
    ) or len(set(ids)) != len(ids):
        raise ValueError('gateway_launch_config_invalid')
    return ids


if __name__ == '__main__':
    print(','.join(gateway_launch_ids()))

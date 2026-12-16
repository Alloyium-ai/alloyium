#!/usr/bin/env python3
"""Create only consumer-specific bootstrap material on the management host."""
import argparse
import shutil
from pathlib import Path
from ops import private_file, require, save


def main() -> None:
    """Use the actual nested enrollment paths inside the application mounts."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--redis-url-file', type=Path, required=True)
    parser.add_argument('--trust-file', type=Path, required=True)
    args = parser.parse_args()
    private_file(args.redis_url_file); private_file(args.trust_file)
    private = args.root / 'private'
    for directory in ['consumer', 'anchor']:
        for name in (['state.json', 'state.key'] if directory == 'consumer' else ['anchor.json', 'anchor.key']):
            private_file(private / directory / 'agentgate-control' / name)
    target = private / 'bootstrap'; target.mkdir(parents=True, exist_ok=True, mode=0o700)
    require(not (target / 'bootstrap.json').exists(), 'bootstrap_already_exists')
    shutil.copyfile(args.trust_file, target / 'trust.json'); (target / 'trust.json').chmod(0o600)
    save(target / 'bootstrap.json', {'schema': 'alloyium.mcp.tunnel.bootstrap.v1',
         'redis_url': args.redis_url_file.read_text().strip(), 'deployment_id': 'dev',
         'subject': 'agentgate-control', 'source_observation_required': True,
         'trust_file': '/run/agentgate/trust.json',
         'state_file': '/var/lib/agentgate-consumer/agentgate-control/state.json',
         'state_key_file': '/var/lib/agentgate-consumer/agentgate-control/state.key',
         'anchor_file': '/var/lib/agentgate-anchor/agentgate-control/anchor.json',
         'anchor_key_file': '/var/lib/agentgate-anchor/agentgate-control/anchor.key'})
    print('CONSUMER_SPECIFIC_BOOTSTRAP_PASS')


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Verify this immutable P4 material bundle; does not invoke Docker or models."""
import argparse
import hashlib
import json
from pathlib import Path


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check(ok, message):
    if not ok:
        raise ValueError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--originals', action='store_true', help='also compare exports to local runs/ originals')
    args = parser.parse_args()
    bundle = Path(__file__).resolve().parent
    repo = bundle.parents[2]
    index = json.loads((bundle / 'artifacts.json').read_text())
    for item in index['files']:
        path = repo / item['path']
        check(path.is_file() and path.stat().st_size == item['bytes'] and sha(path) == item['sha256'], f"artifact differs: {item['path']}")
    exports = json.loads((bundle / 'evidence/exports.json').read_text())
    for item in exports:
        dest = repo / item['export']
        check(dest.stat().st_size == item['bytes'] and sha(dest) == item['sha256'], f"export differs: {dest}")
        if args.originals:
            source = repo / item['source']
            check(source.is_file() and source.stat().st_size == item['bytes'] and sha(source) == item['sha256'], f"local original differs: {source}")
    env = json.loads((bundle / 'evidence/regression-02/environment.json').read_text())
    sources = json.loads((bundle / 'evidence/producer/source-map.json').read_text())
    for source, expected in env['sources_sha256'].items():
        check(sha(bundle / sources[source]) == expected, f"recorded producer source differs: {source}")
    print(json.dumps({'artifacts': len(index['files']), 'bytes': sum(i['bytes'] for i in index['files']), 'exports_verified': len(exports), 'originals_checked': args.originals, 'recorded_producer_sources': len(env['sources_sha256'])}, indent=2))


if __name__ == '__main__':
    main()

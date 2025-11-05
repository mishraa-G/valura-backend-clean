#!/usr/bin/env python3
# print_k6_summary.py
# Usage: python3 print_k6_summary.py summary.json

import json
import sys

if len(sys.argv) < 2:
    print("Usage: print_k6_summary.py <summary.json>")
    sys.exit(1)

path = sys.argv[1]
with open(path) as f:
    s = json.load(f)

metrics = s.get('metrics', {})

print('\nK6 Summary\n==========')

def safe_get(m, k):
    if not m:
        return None
    return m.get(k)

# Helpful metrics to print
candidates = [
    ('http_reqs', 'Total Requests'),
    ('http_req_duration', 'Request Duration (ms)'),
    ('http_req_failed', 'Request Failed'),
    ('checks', 'Checks'),
]

for key, label in candidates:
    m = metrics.get(key)
    if not m:
        continue
    values = m.get('values') or m.get('data') or {}
    print(f"\n{label} ({key}):")
    if isinstance(values, dict):
        for k in ['count','rate','min','max','avg','p(50)','p(90)','p(95)','p(99)','successRate']:
            if k in values:
                print(f"  {k:8}: {values[k]}")
    else:
        print(f"  {values}")

# Print root_group summary if present
root = s.get('root_group')
if root:
    print('\nroot_group summary:')
    print(json.dumps(root, indent=2))

print('\nSummary file:', path)

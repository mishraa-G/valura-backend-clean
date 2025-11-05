#!/usr/bin/env python3
"""
Simple resilient SSE client for demo use.
Usage:
  python3 load-test/sse_client.py [--url http://localhost:8080/stream]

This client reconnects on disconnect, prints timestamps and events, and backs off on repeated failures.
Requires: requests
  pip3 install requests
"""
import requests
import time
import sys
import argparse

parser = argparse.ArgumentParser()
parser.add_argument('--url', default='http://localhost:8080/stream')
args = parser.parse_args()

URL = args.url

BACKOFF = 1.0
MAX_BACKOFF = 30.0

print(f"Connecting to SSE stream at: {URL}")

while True:
    try:
        with requests.get(URL, stream=True, timeout=90) as resp:
            resp.raise_for_status()
            print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Connected (status {resp.status_code})")
            BACKOFF = 1.0
            # iterate over the raw stream by lines
            for raw in resp.iter_lines(decode_unicode=True):
                if raw is None:
                    continue
                if raw == '':
                    # event delimiter
                    continue
                # SSE lines are like: 'data: {...}' or comments starting with ':'
                if raw.startswith(':'):
                    # heartbeat/comment
                    # print heartbeat with timestamp
                    print(f"[{time.strftime('%H:%M:%S')}] heartbeat")
                    continue
                if raw.startswith('data:'):
                    payload = raw[len('data:'):].strip()
                    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] EVENT: {payload}")
                else:
                    # other SSE fields (id:, event:), print raw
                    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {raw}")
    except KeyboardInterrupt:
        print('\nInterrupted by user, exiting')
        sys.exit(0)
    except Exception as e:
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Connection error: {e}")
        print(f"Reconnecting in {BACKOFF:.1f}s...")
        time.sleep(BACKOFF)
        BACKOFF = min(MAX_BACKOFF, BACKOFF * 2)

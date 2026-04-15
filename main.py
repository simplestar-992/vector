#!/usr/bin/env python3
"""
Vector - Observability data pipeline
Collect, transform, and route logs/metrics
"""
import json
import sys
from typing import Dict, List, Callable

class Pipeline:
    def __init__(self):
        self.transforms: List[Callable] = []
        self.sinks: List[Callable] = []
    
    def transform(self, fn: Callable):
        self.transforms.append(fn)
        return self
    
    def sink(self, fn: Callable):
        self.sinks.append(fn)
        return self
    
    def process(self, event: Dict) -> Dict:
        for transform in self.transforms:
            event = transform(event)
        for sink in self.sinks:
            sink(event)
        return event

# Built-in transforms
def parse_json(event: Dict) -> Dict:
    if 'raw' in event:
        try:
            return {**event, **json.loads(event['raw'])}
        except:
            return event
    return event

def add_timestamp(event: Dict) -> Dict:
    from datetime import datetime
    event['timestamp'] = event.get('timestamp', datetime.utcnow().isoformat())
    return event

def add_hostname(event: Dict) -> Dict:
    import socket
    event['hostname'] = event.get('hostname', socket.gethostname())
    return event

def filter_level(min_level: str) -> Callable:
    levels = {'trace': 0, 'debug': 1, 'info': 2, 'warn': 3, 'error': 4}
    min_val = levels.get(min_level.lower(), 0)
    
    def filter_fn(event: Dict) -> Dict:
        return event if levels.get(event.get('level', 'info').lower(), 0) >= min_val else None
    
    return filter_fn

def rename_fields(mapping: Dict[str, str]) -> Callable:
    def transform(event: Dict) -> Dict:
        for old, new in mapping.items():
            if old in event:
                event[new] = event.pop(old)
        return event
    return transform

# Built-in sinks
def to_stdout(event: Dict):
    print(json.dumps(event))

def to_file(filename: str):
    def sink(event: Dict):
        with open(filename, 'a') as f:
            f.write(json.dumps(event) + '\n')
    return sink

def to_elasticsearch(host: str, index: str):
    import requests
    def sink(event: Dict):
        requests.post(f"{host}/{index}/_doc", json=event)
    return sink

def to_s3(bucket: str, region: str):
    import boto3
    s3 = boto3.client('s3', region_name=region)
    
    def sink(event: Dict):
        import datetime
        key = f"logs/{datetime.datetime.utcnow().strftime('%Y/%m/%d')}/{event.get('id', 'unknown')}.json"
        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(event))
    return sink

# CLI
def main():
    if len(sys.argv) < 2:
        print("Usage: vector <config.json>")
        sys.exit(1)
    
    with open(sys.argv[1]) as f:
        config = json.load(f)
    
    pipeline = Pipeline()
    
    # Load transforms
    for t in config.get('transforms', []):
        if t['type'] == 'parse_json':
            pipeline.transform(parse_json)
        elif t['type'] == 'add_timestamp':
            pipeline.transform(add_timestamp)
        elif t['type'] == 'filter_level':
            pipeline.transform(filter_level(t['min_level']))
    
    # Load sinks
    for s in config.get('sinks', []):
        if s['type'] == 'stdout':
            pipeline.sink(to_stdout)
        elif s['type'] == 'file':
            pipeline.sink(to_file(s['filename']))
        elif s['type'] == 'elasticsearch':
            pipeline.sink(to_elasticsearch(s['host'], s['index']))
    
    # Process stdin
    for line in sys.stdin:
        try:
            event = json.loads(line)
            pipeline.process(event)
        except:
            pass

if __name__ == "__main__":
    main()
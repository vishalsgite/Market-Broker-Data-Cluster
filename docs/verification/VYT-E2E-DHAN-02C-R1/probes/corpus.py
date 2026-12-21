import json, sys
from pathlib import Path
sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'VYT-E2E-DHAN-02C' / 'probes'))
import oracle

with oracle.connect(sys.argv[1]) as send, open(sys.argv[2], 'x', encoding='utf8') as target:
    def collect(*args, **options):
        result = send(*args, **options)
        for item in result.get('results', []):
            packet = item['evidence']
            print(json.dumps(packet), file=target)
        return result
    oracle.verify(collect)

# 02 · Source identity

At intake each canonical vishalsgite repository was on main with zero incoming or outgoing commits, no tracked changes and no untracked work. This phase writes only MBDC. All 65 files under the original 10A evidence directory matched their intake byte digests.

| Repository | Intake main |
|---|---|
| Market-Broker-Data-Cluster | 704999fcbeee1259cd0bc22b01e65ee5d8e51ded (production f73600082b5afd06141edd1cb40e52f5726f4901) |
| broker-session-service | a1627817bb70687baaa6c0c75440fd03292a1cab |
| Quantitative-Financial-Analytics-Engine | 7031f001a1f75923cbd139f1b599b1cdd34fff54 |
| global-market-intelligence-engine | ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365 |
| nifty50-sentinel | 525390de12d909c1f88e024b095fd174f7618986 |
| feature-engineering | 9a1c90cee241f92a82e0e03fce9583ee37050ecd |

| Inputs | Files | SHA-256 |
|---|---:|---|
| Intake | 1,202 | 5234390f5a84f49e75bbc28ba0578aded426ffc60a4a19699e0ef65a7f2b1c8c |
| Candidate | 1,211 | 41432b0a01e03033401a2fd3515ecab37b39d64b294846431f99933431fcf5e4 |
| BSS build sources | 21 | 26aebc70a1f0e2b7caeb1b089471b7fb7615b8804229bd10d8e642a7312fb610 |
| BSS fixture jar | 1 | 73e987cffd658d059d27287dbe1550d5808e9c1cb82ed4a401e1a02a5240df2b |

MBDC diff covers 23 edited and 5 new production Java files, V67, a dated timetable, 6 edited and 2 new Java test files. See [production paths](04-CALENDAR.md), [review operations](06-HISTORY.md) and [custody](08-CUSTODY.md). Compute source identity on a clean checkout with Python 3.

```python
from pathlib import Path
import subprocess
from hashlib import sha256
files = sorted(p for p in subprocess.check_output(["git","ls-files"], text=True).splitlines()
               if p.startswith(("src/",".mvn/","flink-datalake/src/","rust/"))
               or p in ("pom.xml","flink-datalake/pom.xml"))
lines = [sha256(Path(p).read_bytes().replace(b"\r\n",b"\n")).hexdigest()+"  "+p+"\n" for p in files]
print(len(files), sha256("".join(lines).encode()).hexdigest())
```

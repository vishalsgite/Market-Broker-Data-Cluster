"""Independent review of the immutable R1 exports. No inference of missing trade content."""
from pathlib import Path
import csv
from collections import Counter
root=Path(__file__).resolve().parents[2]/'VYT-E2E-DHAN-02C-R5A-R1'
def load(path):
    with (root/path).open(encoding='utf-8-sig') as f:return list(csv.DictReader(f))
def evaluate():
    obligations=load('mandatory.csv')
    assert Counter(x['verdict'] for x in obligations)=={'VERIFIED':34,'FAILED':8}
    good={x['run'] for x in obligations if x['typed']!='UNAVAILABLE'}
    exports=[r for r in load('capacity.csv') if r['run'] in good]
    assert len(exports)==len(good)==41
    totals=[sum(int(r[k]) for r in exports) for k in ('sql','typed','misses','endBacklog')]
    print('COMPLETED',len(exports),*totals)
    assert totals==[4093300,4349345,17138,1299],totals
    incidents=[r for r in load('17-CORRELATED-INCIDENTS.csv') if r['run'] in good]
    assert sum(int(r['count']) for r in incidents)==17138
    episodes=len(incidents)
    assert episodes==42,episodes
    [failure]=load('failed-drain.csv')
    assert failure['run']=='syncLong1-2'
    assert [int(failure[k]) for k in ('scheduled','offered','verified','retired','consumerCompleted')]==[927000]*2+[926764]*3
    groups=load('failed-native.csv')
    seen=Counter(i for r in groups for i in range(int(r['firstFrame']),int(r['firstFrame'])+int(r['count'])))
    assert len(seen)==926764 and set(seen.values())=={1}
    gap=set(range(2501,929501))-seen.keys()
    affected=load('refusal-window.csv')
    assert gap==set(range(105491,105727))=={int(x['frame']) for x in affected}
    assert len(affected)==236 and len({x['scope'] for x in affected})==48
    assert 'syncLong1-2,WRITE_CLOSE,99496794600,732597000,104947,0' in (root/'intervals.csv').read_text().splitlines()
    assert 'PROOF 927000 926764 926764 926764 ' in (root/'aborted-observations.txt').read_text()
    assert load('failed-listener.csv')[0]['startOffset']=='2500'
    print('HISTORICAL unconfirmed interval',min(gap),max(gap),len(gap),'scopes',48,'incidents',episodes)
    for r in load('revocation.csv'):
        assert [int(r[k]) for k in ('submitted','published','rejected','visibleL1')]==[48,24,24,48]
if __name__=='__main__':evaluate()

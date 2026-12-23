"""Run the independent oracle against deliberate corruption of the saved SQL evidence."""
import re
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from oracle import solution,HERE
from csv import DictReader

def controls():
    path=HERE.parent
    with (path/'fingerprints.csv').open() as f:
        [roster]=[x['roster'] for x in DictReader(f) if x['name']=='golden']
    data=(path/'golden-evidence.txt').read_text().splitlines()
    solution(data,roster)
    cases={"dropped":data[:-1],"extra":data+[data[-1]],"reordered":data[::-1]}
    for field,substitute in (
        ("PRICE","0"),("OI","-1"),("LAST_QUANTITY","0"),("INDEX_CHANGE","0"),
        ("securityId","7"),("quantity","-1"),("orderCount","-1"),("lastTrade","0"),
        ("receipt","0"),("knownAt","0"),("component","8"),("mapping","81"),("price","0"),
        ("role",'"LIVE"'),("frame","2500"),("packet","5000"),("VOLUME","0")):
        pattern='("'+field+r'"\s*:\s*)("[^"]*"|-?\d+(?:\.\d+)?)'
        altered,n=re.subn(pattern,lambda m:m[1]+substitute,"\n".join(data),count=1)
        assert n==1 and altered!="\n".join(data),field
        cases[field]=altered.splitlines()
    for k,lines in cases.items():
        try:solution(lines,roster)
        except (AssertionError,IndexError):print("detected",k)
        else:raise AssertionError("undetected "+k)

if __name__=="__main__":controls()

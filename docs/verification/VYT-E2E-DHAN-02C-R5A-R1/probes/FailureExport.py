# Produce a disposable TimedPath copy. Export failed-drain observations before the original assertion.
from pathlib import Path
import sys
source=Path(__file__).with_name("TimedPath.java").read_text(encoding='utf8')
anchor='            require(physical==n,"unexpected physical log end");'
extra=r'''            if (physical!=n) {
                // Failure evidence only. All observation and independent SQL sampling has ended.
                System.out.println("FAILED_END "+serial+" "+physical+" "+n+" "+seen[0]+" "+order[0]+" "
                        +(long)(counter(registry,"admitted")-ok0)+" "+(long)(counter(registry,"refused")-no0)+" "
                        +(long)(registry.counter("native.shadow.submitted").count()-submitted)+" "
                        +spool.pending()+" "+spool.quarantineCount()+" "+gap(spool)+" "+peakQueue);
                try(var ranges=Files.newBufferedWriter(file("failed-ranges"));
                    var unresolved=Files.newBufferedWriter(file("failed-unresolved"));
                    var late=Files.newBufferedWriter(file("failed-late"));
                    var kinds=Files.newBufferedWriter(file("failed-types"));
                    var transactions=Files.newBufferedWriter(file("failed-transactions"));
                    var pressure=Files.newBufferedWriter(file("failed-samples"))){
                    for(int i=0;i<n;) {
                        int j=i+1;
                        while(j<n && visible[j]==visible[i])j++;
                        ranges.write(i+","+j+","+(visible[i]==Long.MAX_VALUE?-1:visible[i]-start)+"\n");
                        i=j;
                    }
                    int[] visits=new int[instruments+1];
                    for(int i=0;i<n;i++){
                        int k=instrument(tape[i]);
                        if(visits[k]++<16 || i<144)kinds.write(i+","+k+","+tape[i][0]+"\n");
                        if(visible[i]==Long.MAX_VALUE || sqlTime[i]>250000000L) {
                            var sink=visible[i]==Long.MAX_VALUE?unresolved:late;
                            sink.write(i+","+k+","+(scheduled[i]-start)+","+offered[i]+","+arrived[i]+","
                                    +(visible[i]==Long.MAX_VALUE?-1:sqlTime[i])+"\n");
                        }
                    }
                    for(var t:commits.transactions)
                        transactions.write((t[0]-base)+","+t[1]+","+(t[2]-start)+","+(t[3]-start)+"\n");
                    for(var row:trace)
                        pressure.write(Arrays.toString(row).replace("[","").replace("]","").replace(" ","")+"\n");
                }
                Files.write(file("failed-checkpoints"),checkpoints);
                System.out.printf("FAILED_SQL %d %d %d%n",offset(admin,cfg)-base,typed,
                        sql.queryForObject("select count(*) from typed_market_observations",Long.class)-typedBase);
            }
'''
if source.count(anchor)!=1 or 'long finish=System.nanoTime();' not in source.split(anchor)[0]:
    raise ValueError("Expected post-drain assertion")
out=Path(sys.argv[1])
out.mkdir(exist_ok=False)
(out/"TimedPath.java").write_text(source.replace(anchor,extra+anchor),encoding='utf8')

# Historical controls

Baseline adb00e4. Only rows explicitly marked reproduced are runtime findings at the specified boundary. NOT REPRODUCED can mean no experimental proof, and never certifies absence. See observed.txt, rust/sidecar/src/legacy_controls.rs and probes/v2.py. The diagnostic tests deliberately characterize the obsolete decoder. Production v3 routes these providers through evidence.rs.

ID | Baseline classification | Case | Evidence or limitation | v3 disposition
---|---|---|---|---
C01|REPRODUCED|OI|Rich 1 quote 0 and v2 real batch 1 offered zero accounted|Dhan 5 emits OI_ONLY. NativeContractTest
C02|REPRODUCED|Reference|Code 6 rich 1 quote 0|One packet two ordered journal components
C03|REPRODUCED|Nontrade gate|5 6 7 50 rich one each and no quote|Packet evidence includes status and disconnect without price
C04|REPRODUCED|Trade clock|LTT 1 became exchange 1|Dhan last_trade only. ReductionProbe
C05|REPRODUCED|Stale|Legacy validation returned StaleTimestamp|Old LTT does not gate new book. Still no live authority
C06|NOT REPRODUCED|Absent clock|Zero LTT gave None in decoder. Other fallback boundaries unproven|No exchange field synthesized
C07|REPRODUCED|Open mutation|Legacy duplicate true|Independent coordinates and full word comparison
C08|PARTIALLY REPRODUCED|Other fields|Signed change mutation invisible. Not every v2 field tested|127 Kite and 154 Dhan mutations in oracle.py
C09|REPRODUCED|OI presence|Partial quote OpenInterestCollapse|T3 and T4 keep OI
C10|REPRODUCED|Volume|Ticker VolumeDecreased|No volume word in ticker
C11|REPRODUCED|Zero close|OhlcInconsistent under zero fixture|UNKNOWN plus retained bits. Provider behaviour unconfirmed
C12|REPRODUCED|NaN|Legacy paise 0|INVALID_NUMBER retained outside typed state
C13|REPRODUCED|Width|Sell UINT32_MAX saturated to INT32_MAX|U32 words. Depth outside Java width is evidence only
C14|REPRODUCED|Kite change|Equal legacy decoded values|Signed word -77 and 12 in separate SQL rows
C15|REPRODUCED|Kite time|LTT became exchange 3|Separate words match six shapes
C16|PARTIALLY REPRODUCED|Same frame|Batch repeated ticker counted duplicate. Single frame loss at signed index decode|Two indices in one frame persisted
C17|NOT REPRODUCED|Retry|Immediate repeated ticker counted duplicate. No v2 economic double effect demonstrated|Three exact retries reconciled
C18|REPRODUCED|Batch result|Mixed requested 3 published 1 duplicate 1 rejected 0 errors 0|Per packet outcomes and full coverage check
C19|PARTIALLY REPRODUCED|Queue|Source shows queue offer is success before durability. No saturated process proof on v2|Disk quota refusal and pending count tested
C20|PARTIALLY REPRODUCED|Sidecar death|Source shows memory queue and legacy Java fallback. No v2 process kill proof|CrashProbe and NativeContractTest
C21|PARTIALLY REPRODUCED|Kafka offline|R2 documented pre-ack gap. No physical v2 loss established here|CustodyRate closed port retained 1
C22|PARTIALLY REPRODUCED|Replay identity|Old raw records lack original capture. Payload rewrite not proven|Frame equality and SQL duplicate check
C23|NOT REPRODUCED|Restart|No v2 restart double economic effect demonstrated|Kill and duplicate reconciliation
C24|PARTIALLY REPRODUCED|Handover|Legacy provider context persists across mapping updates. No owner collision demonstrated|Pinned master and mapping fence. Connection isolation incomplete
C25|REPRODUCED|Structural failure|Declared two Kite packets decoded one|Whole-frame preflight and 207 prefixes
C26|PARTIALLY REPRODUCED|Conflict|Old wire coordinate not part of legacy dedup. Open mutation treated as duplicate|Spool and DB reject changed evidence
C27|NOT REPRODUCED|Fallback race|Independent durable overlap not proven in old route|Shadow cannot publish a live trade
C28|REPRODUCED|Poison|Bad first legacy JSON line prevented valid successor replay. Both remained|Separate v3 file quarantine. No automatic migration
C29|NOT REPRODUCED|Interrupted retirement|No lost confirmed v2 record demonstrated|v3 reply discard and A-B-A protection. Power loss not tested
C30|PARTIALLY REPRODUCED|Consumer|Loss precedes Kafka for v2 OI. QFAE numeric tree loses 89 ns on fixture|Dedicated SQL reader. Downstream shadow adoption deferred

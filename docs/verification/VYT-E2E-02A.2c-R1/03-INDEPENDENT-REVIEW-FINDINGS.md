# Independent counterexamples

The four baseline test methods failed assertions against the reviewed production code. No compilation failure is counted as a reproduction. The append-only test overlays are in redSQL.txt and redIce.txt. redSQL reflects the completion checkpoint, including two standalone Flink fixtures outside main Maven compilation. The validator class name was fully qualified for the subsequent Flink run. before.py regenerates each checkpoint independently.

## R1-01

ArchiveReplayTest had encoded a completed close one second after the start. ArchiveRevisionHistory.liveAt compared availability to the opening coordinate. PostgreSQL JSONB reconstruction returned 100 at +1 and +59 seconds. This is real reader behavior with imported evidence. No call from the normal HTTP controller to this reader was found. The archive validator independently accepted an external bar with impossible availability. The earlier example does not prove a live provider generated it. CommittedCandleStore ordinarily schedules minute rebuilds for +61 seconds and CommittedCandleReconstruction gates rollups on end time. BackfillWorker filters incomplete intervals. Neither guard validated arbitrary stored, forwarded or replayed bars.

## R1-02

The existing two-minute reclaim logic updated the row correctly, but completion selected only the logical UUID. A real worker held an acquired object outside its claim transaction while another transaction aged the database timestamp. After the successor claimed by ID and completed or remained active, the first worker resumed. Every late terminal write used the actual JDBC repository. Its stale results reopened, exhausted or falsely acknowledged the successor's work. This affected both scheduled and immediate delivery. An active Kafka send can outlive ownership even with V59.

## R1-03

The reader and derivation processor use IcebergRowDeltaWriter selection. Equal maxima omitted the source and original clock. A separate writer path dropped any incoming sequence at or below the committed maximum without reading its values. Tests on an actual local Iceberg table reproduced both branches, including reversed batches. Nine of fifteen tests of conflict handling returned silently. Distinct providers, tokens and close values already raised ambiguity within a batch. They failed at the committed-row boundary. See 11 for the complete matrix.

None of these fixtures measures actual incident frequency or proves production data was corrupted.

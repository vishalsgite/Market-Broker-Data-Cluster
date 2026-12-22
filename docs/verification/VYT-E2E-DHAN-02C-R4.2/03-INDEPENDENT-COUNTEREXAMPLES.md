# R4.1 independent reconciliation

R4.1 opening-1 reported 38 outstanding at the first second. Subtracting 38 from the nominal 1030 gives 992 already observed. Bursts starting at indices 0 through 1024 include 17 complete blocks. Exactly 1088 were scheduled strictly before the cutoff, so the same historical SQL sample implies 96 outstanding. This is a corrected estimate only. The old loop consumed one missed cutoff per query and could credit later rows to earlier boundaries. Per-query timestamps were unavailable. See historical-estimates.csv.

At ten seconds both old ten-sample means contain the entire sequence. Any trace gives zero. A counterexample with values 1 through 5 followed by 100 through 104 gives 99 with split windows. See CutoffTest.sameWindowCanNeverProveStability.

All 352 archived opening misses were in the first six groups, split 64, 64, 64, 64, 64, 32. Their scheduled coordinates end at 310,679,611 ns. All 48 scopes occur and 345 exceed the threshold after receipt. Historical long-2 has 410 misses from 368,040,776,699 to 368,441,747,572 ns. Repeat-2 has 277 from 682,439,805,825 to 683,985,436,893 ns. Both span 48 scopes. Counts from the recorded receive boundary are 409 and 211. R4.1 lacks the listener commit trace needed to distinguish processing from observer delay conclusively.

The unchanged SocketTrial ran three fresh openings before edits. All three failed. Run three used JFR. The separate control is the instrumented R4.1 path. Screen is the development path after preparation and before the final fixed-label meter and pattern adjustments. Neither counts as a mandatory trial.

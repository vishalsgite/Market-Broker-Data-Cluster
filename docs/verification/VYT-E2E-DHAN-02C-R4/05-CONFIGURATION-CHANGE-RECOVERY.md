# Limits and interpretation

The R3 grouped reader used current acquisition limits during restoration. Singletons followed a different path. New acquisition still validates frame size and configured sealing limits. Historical read uses the existing format ceilings of 1 MiB per frame, 2 MiB per singleton, 8 MiB per group and 64 members. This keeps recovery possible after tuning. Operators must provision memory for format ceilings even after lowering acquisition limits. The 8 MiB prefix budget still limits file selection. A smaller batch or singleton mode advances an existing segment with the same hash-bound cursor.

Current pending count and aggregate byte quotas still gate startup. Restore sufficient room if existing evidence exceeds them. Reserve protects new writes. It cannot disqualify an existing capture. Unsupported envelope versions or sizes require investigation. Read failures and missing authority are distinct from proven corruption.

Topic, master, mapping and the canonical binding digest must agree before dispatch. Changed terms, scale or contract mean withheld evidence. Reordering the same roster is harmless. A withheld file is skipped on later selections, allowing separately bound files to progress. Restore the exact authority and restart for reconsideration. There is no lookup of a substitute roster. The immutable authority and packet verification rules from R1 remain in force.

See RecoveryReviewTest.existingFilesSurviveTighterAcquisitionLimit, recoveredCursorSmallerFileAndBatchThenExpandedLimits, authorityIsIndependentOfOperationalLimits and partialLegacyRepeatedQuarantineAcrossReopen.

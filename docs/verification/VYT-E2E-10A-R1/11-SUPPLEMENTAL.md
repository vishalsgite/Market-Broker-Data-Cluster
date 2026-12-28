# 11 · Supplemental scenarios

| R1 case | Executable witness | Expected discriminator |
|---|---|---|
| C01 | ContractSessionsTest.mixedTradingDateAndAllFrames | 375 versus 390 and inverse controls, dated regime, time zone, expiry and frame alignment |
| C02 | ContractSessionsTest.auctionScheduleIsNotAnIndexTradeOrAConstituentGrant | No index CAS. Uncertain tail for unknown CAS 1 equity, bounded approved window and old cut |
| C03 | ContractSessionsTest.noScheduledBucketsIsDifferentFromMissingOrUncertain | Missing, explicit no-trade, withdrawal |
| C04 | ContractSessionsTest.scopedHaltsCorrectionsAndCalendarCutsSurviveReopen | Distinct scope, no authority, missing/duplicate predecessor, halt, resumed, corrected, withdrawn, revised hours |
| C05 | HybridSelectionTest.resumeDoesNotReadAStillFreshHaltedPacketOrRefreshItsTradeClock | T+3 withheld after T+4 restart, OI independent, new counter baseline |
| C06 | InMemoryCandleAggregatorTest.haltLearnedBeforeWatermarkWithholdsPreviouslyOpenBucket | One pending bucket, zero emitted, zero retained as active |
| A01 | MarketReviewTest.fixedNextDayCandidateRequiresScopedIndependentApprovalAndKeepsOriginal | 102 then 105, predecessor and cut, withdrawal without rewrite |
| A02 | AuthorityRace.competingDecisionsHaveOnePredecessorAndOneSuccessor | 105 and 106 race, one effect |
| A03 | MarketReviewTest.authorizedReplacementSurvivesRollbackAndRepeatedAcknowledgement | Corrected price, OI 0 and volume 45, two physical records one revision, stale owner blocked |
| D01 | DeathProbe | Abrupt exits, durable replay, application coverage discontinuity |
| H01 | ProducerFixture | Five Kafka positions, independent clocks, level-by-level values and candle controls |
| H02 | capture.py | Packaged Spring context, retained reference, independent Dhan sides, schedule and notices |

Re-execution of the historical 10A checks uses the [existing drivers](../VYT-E2E-10A/history/extra/README.md). RosterChecks, BoundaryChecks, SegmentHistory, TemporalChecks, EligibilityChecks, BrokerEvidence, DualCharts, BackfillReplay, CorporateAndCandle and BulkInterrupted ran using a scratch classpath and no owner configuration. Only the child classpath path in BackfillReplay was redirected to scratch. These diagnostics are distinct from Maven occurrences. Their direct component construction exercises legacy and provider controls. ContractSessionsTest and the application context exercise the additional dependency.

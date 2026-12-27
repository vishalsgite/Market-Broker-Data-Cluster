# Hybrid authority

Kite retains analytical candle authority. Dhan can supply distinct price, OI, volume, day and depth reference groups under explicit rules and contracted identity. Current hybrid decisions cannot become a trade, a complete tick history or a candle contribution. They preserve policy, source, input clocks, reasons, continuity and master. `HybridAuthority` records these at the decision boundary. Replays do not grant current eligibility. Broker IV and Greeks stay provider fields.

| Run | Tested boundary and result | Witness |
|---|---|---|
| H01 | Kite-only owner, fixture session, WS capture, normalized committed records and SQL. | BSS packaged acceptance and recovery |
| H02 | Dhan-only selection stores 25000.25 with missing trade clock and rejects a legacy publication. | DhanStartupTest |
| H03 | Independent BSS grants and real JDK loopback connections with spot, context, equity, futures and options. | MarketDayIT, PairBridge |
| H04 | Dhan history close 11, OI zero and volume 100 while Kite 125.75 reached ingestion. Synthetic resolver for this chart. | PairBridge, V62 approved mapping tested separately |
| H05 | Kite history 100/105/98/102, volume 45, OI 123 during Dhan future 112.50 accepted once in SQL. | PairBridge |
| H06 | Two equal prices retained, one price selection, no second provider candle. | HybridGatewayTest |
| H07 | 25100 versus 25102, different snapshots, configured 25100 retained. | HybridSelectionTest |
| H08 | Exchange time and last trade kept independent. Unqualified common bound withheld. | HybridSelectionTest |
| H09 | Dhan OI-only zero with Kite 100.25. Independent replay retained prior 5000000. | HybridGatewayTest |
| H10 | Delayed economic price cannot displace the current one. A last trade after its original receipt never qualifies. | HybridGatewayTest.verifyPriceWitness, DhanAcquisitionTest |
| H11 | Authorized price fallback 101.25 with volume withheld and continuity unproven. | HybridGatewayTest |
| H12 | Stale grants withhold provider-specific use. Other origin remains independent. | PairBridge |
| H13 | 806 leaves the login intact and denies affected local Data API use. A different credential generation alone does not lift denial. | PairBridge, DenialProbe, DhanEntitlementTest |
| H14 | Both BSS endpoints down through the cutoffs. Both inputs empty in the independent reference test. | PairBridge and HybridSelectionTest |
| H15 | Separate recovery order, current prices and transition waiting verified. | PairBridge, MarketDayIT, HybridSelectionTest |
| H16 | Equal-key historical backfill and live bar remain distinct by source. Authoritative conflict does not sum them. | CND-18, JdbcHistoricalBackfillRepositoryTest |
| H17 | Refresh the Dhan master with the original Kite grant still usable. Require a new spot sample. Two distinct Dhan masters before rotation. | Additional boundary rehearsal |
| H18 | Restore a fresh G2 session for each provider on independent channels. | MarketDayIT, BudgetBridge |
| H19 | Economic equality across providers never collapses independent source rows. A true delivery retry has one logical effect. | HybridGatewayTest, DeliveryIntegrityTest |
| H20 | Duplicate assignments and unapproved index depth fail configuration. | HybridSelectionTest, RestrictedDhanGrantTest |
| H21 | Fresh price without OI cannot fabricate the absent field. | HybridSelectionTest |
| H22 | Receipt-only OI survives stale trade clocks including the six 0/5/14/15/16/60 s cases. | HybridSelectionTest, HybridGatewayTest |
| H23 | Ordinary five levels and dedicated books are separate. Partial sides do not authorize simultaneous liquidity. | DhanWireTest, DepthTierProbe |
| H24 | Missing chain legs stay absent. Signed Greeks and original snapshot identity separate from streaming prices. | DhanProductTest, DhanAcquisitionTest |
| H25 | Restart BSS processes independently over retained state during dual service operation. | MarketDayIT, PairBridge |

The [matrix](02-COMPLETE-546-SCENARIO-MATRIX.csv) identifies the scope of each assertion. The runs above include service, SQL and reducer checks at different boundaries. H04/H05 check cross-role concurrency. They make no claim of an archive for the concurrent HTTP response.

## Same historical instrument

DualCharts used NIFTY 25000 CE expiring 2027-01-05. Provider identifiers 50001 and 111 mapped to `67711a02-a470-32a7-a6af-0abea6e1f2e7`. Four offers produced two independent intents. Kite 102.25 with OI zero and Dhan 103.50 with OI 773 flagged PROVIDER_DIFFERENCE. Each configured preference selected one event. A later replay retained the explicit original event. A change of OI alone from 0 to 17 was also visible. Seven incompatible approvals, absent OI, missing evidence and the wrong option side stayed ineligible.

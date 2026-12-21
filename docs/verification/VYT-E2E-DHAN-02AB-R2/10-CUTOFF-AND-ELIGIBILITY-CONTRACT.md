# Explicit temporal policy

TemporalMarketState.Cell.eligibility returns NO_CUTOFF when the cutoff is absent. Update.contributesPrice therefore denies an otherwise valid price. A missing budget gives NO_BUDGET for a known, timed cell. A negative duration is a configuration error and throws IllegalArgumentException when evaluated. Zero permits only zero economic age. Exact age equal to the budget passes. One nanosecond more is stale.

A timestamp before known-at cannot qualify. A withdrawn cell, missing authority, an invalid or future update, an old revision and a non-live role do not qualify as current live price input. The no-argument price contribution remains denied. No age limit is supplied implicitly. Freshness of price does not imply freshness of other fields or individual trade execution. See R2BoundaryTest.cutoffPolicy, R2ReviewTest.cutoff and the inherited temporal tests.

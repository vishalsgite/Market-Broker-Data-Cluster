package com.marketdata.ingestion.model;

public record RawMarketDepth(
        RawDepthLevel[] buyLevels,
        RawDepthLevel[] sellLevels
) {
    public RawMarketDepth {
        if (buyLevels != null && buyLevels.length > 5) {
            throw new IllegalArgumentException("Depth levels cannot exceed 5");
        }
        if (sellLevels != null && sellLevels.length > 5) {
            throw new IllegalArgumentException("Depth levels cannot exceed 5");
        }
        buyLevels = buyLevels == null ? null : buyLevels.clone();
        sellLevels = sellLevels == null ? null : sellLevels.clone();
    }


    @Override
    public RawDepthLevel[] buyLevels() {
        return buyLevels == null ? null : buyLevels.clone();
    }

    @Override
    public RawDepthLevel[] sellLevels() {
        return sellLevels == null ? null : sellLevels.clone();
    }
}
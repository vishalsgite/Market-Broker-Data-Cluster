package com.marketdata.connectivity.dhan;

import java.util.OptionalInt;

/**
 * Feed Disconnect (response code 50) handling for the DhanHQ v2 Live Market Feed.
 *
 * <p>Layout (https://dhanhq.co/docs/v2/live-market-feed/): 8-byte Little Endian response
 * header, then bytes 8-9 = int16 LE disconnection reason code. Reason codes are the
 * "Data API Error" table of the annexure (https://dhanhq.co/docs/v2/annexure/).</p>
 */
public final class DhanFeedDisconnect {

    public static final int RESPONSE_CODE = 50;
    public static final int PACKET_BYTES = 10;

    private DhanFeedDisconnect() {
    }

    /** Returns the reason code if {@code payload} is a complete Feed Disconnect message. */
    public static OptionalInt parseReasonCode(byte[] payload) {
        if (payload == null || payload.length != PACKET_BYTES || payload[1] != PACKET_BYTES || payload[2] != 0 || (payload[0] & 0xFF) != RESPONSE_CODE) {
            return OptionalInt.empty();
        }
        return OptionalInt.of((payload[8] & 0xFF) | ((payload[9] & 0xFF) << 8));
    }

    public static boolean isFeedDisconnect(byte[] payload) {
        return parseReasonCode(payload).isPresent();
    }

    /**
     * Reasons an automatic reconnect with the same static token and the same subscription
     * set cannot fix: 804 instrument limit exceeded, 805 too many requests/connections
     * ("further requests may result in the user being blocked"), 806 Data APIs not
     * subscribed, 807 token expired, 808/809/810 authentication failures. Reconnecting on
     * these would only repeat a guaranteed failure (and, for 805, risk an account block),
     * so the connection is SUSPENDED for operator action instead.
     */
    public static boolean isNonRetryable(int reasonCode) {
        return reasonCode >= 804 && reasonCode <= 810;
    }

    public static boolean isEntitlementDenial(int reasonCode) {
        return reasonCode == 806;
    }

    public static boolean isAuthenticationFailure(int reasonCode) {
        return reasonCode >= 807 && reasonCode <= 810;
    }

    public static String describe(int reasonCode) {
        return switch (reasonCode) {
            case 800 -> "Internal Server Error";
            case 804 -> "Requested number of instruments exceeds limit";
            case 805 -> "Too many requests or connections";
            case 806 -> "Data APIs not subscribed";
            case 807 -> "Access token is expired";
            case 808 -> "Authentication Failed - Client ID or Access Token invalid";
            case 809 -> "Access token is invalid";
            case 810 -> "Client ID is invalid";
            case 811 -> "Invalid Expiry Date";
            case 812 -> "Invalid Date Format";
            case 813 -> "Invalid SecurityId";
            case 814 -> "Invalid Request";
            default -> "Undocumented reason";
        };
    }
}

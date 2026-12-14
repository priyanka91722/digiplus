package noc;

import java.time.Instant;
import java.util.Set;

/**
 * Centralized configuration for KPI rules (R1-R7), time grid, and API contract.
 * Isolating parameters here makes live change requests fast and low-risk.
 */
public final class Config {
    public static final String HANDOVER_REF = "NOC-5845";

    public static final Instant FEED_START = Instant.parse("2026-12-07T00:00:00Z");
    public static final int INTERVAL_SECONDS = 300;
    public static final int TOTAL_INTERVALS = 576;
    public static final int DAY2_START_INTERVAL = 288;

    // R2: rows arrive at most 2 hours after their interval
    public static final long MAX_LATENESS_SECONDS = 7200;

    // R3: 1 GB = 1,000,000,000 bytes
    public static final double BYTES_PER_GB = 1_000_000_000.0;

    // R4 & R5: down & incident thresholds (updated from 2 to 3 per 1:30 change request)
    public static final int DOWN_AVAIL_SEC = 0;
    public static final int INCIDENT_MIN_CONSECUTIVE = 3;
    public static final boolean MERGE_OVERLAPPING_SITE_INCIDENTS = true;

    // R7: PRB bounds and vendor ratio correction (CHARLIE sends 0..1 ratio)
    public static final Set<String> PRB_RATIO_VENDORS = Set.of("CHARLIE");
    public static final double PRB_MIN = 0.0;
    public static final double PRB_MAX = 100.0;

    // Sleeping-cell detection tuning
    public static final int SLEEPING_MIN_DAY1_ACTIVE_INTERVALS = 12;
    public static final int SLEEPING_MIN_ZERO_STREAK = 12;

    private Config() {}
}

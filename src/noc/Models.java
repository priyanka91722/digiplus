package noc;

import java.time.Instant;
import java.util.List;

/** Plain data models for cells, maintenance windows, readings, and results. */
public final class Models {

    private Models() {}

    public record CellMeta(
        String cellId,
        String siteId,
        String cluster,
        String vendor,
        int bandMhz,
        String status,
        Instant decommissionedAt
    ) {}

    public record MaintenanceWindow(
        String ticket,
        String siteId,
        String activity,
        Instant startUtc,
        Instant endUtc
    ) {}

    public static final class Reading {
        public long ingestSeq;
        public int intervalIdx;
        public long dlBytesTotal;
        public double prbPct; // Double.NaN if empty
        public int rrcConn;
        public int dropCalls;
        public int callAttempts;
        public int availSec;
        public double intervalTrafficBytes; // computed by R3
    }

    public record Incident(
        String id,
        String siteId,
        String cluster,
        List<String> cellIds,
        int startInterval,
        int endInterval, // inclusive
        Instant startUtc,
        Instant endUtc,  // exclusive (start of endInterval + 5 min)
        int durationMinutes,
        boolean planned,
        String ticket
    ) {}

    public record SleepingCellSuspect(
        String cellId,
        String siteId,
        String cluster,
        String vendor,
        int bandMhz,
        int day1ActiveIntervals,
        int day2AvailableZeroTrafficIntervals,
        int longestZeroStreakIntervals,
        double day1TrafficGb,
        double day2TrafficGb,
        double day1AvgRrc,
        double day2AvgRrc,
        int affectedStartInterval,
        int affectedEndInterval,
        String reason
    ) {}

    public record PipelineSummary(
        long rawRows,
        long cleanReadings,
        long duplicatesDropped,
        double totalTrafficGb,
        int totalIncidents,
        int plannedIncidents,
        int unplannedIncidents,
        double meanPrbPct,
        long validPrbCount,
        long elapsedMillis,
        double rowsPerSecond,
        int workers
    ) {}
}

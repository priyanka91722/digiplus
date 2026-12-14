package noc;

import noc.Models.CellMeta;
import noc.Models.Reading;
import noc.Models.SleepingCellSuspect;
import noc.Pipeline.PipelineResult;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Detects Day 2 sleeping cells: cells reporting full availability (avail_sec > 0)
 * with zero traffic/users during periods that were normally busy on Day 1.
 */
public final class SleepingCellDetector {

    private SleepingCellDetector() {}

    public static List<SleepingCellSuspect> detect(PipelineResult res, boolean verboseDiagnostics) {
        List<SleepingCellSuspect> candidates = new ArrayList<>();

        for (var entry : res.cells.entrySet()) {
            String cellId = entry.getKey();
            CellMeta meta = entry.getValue();
            if ("decommissioned".equalsIgnoreCase(meta.status())) {
                // Skip cells decommissioned during or before Day 2 if they stopped reporting
                if (meta.decommissionedAt() != null) {
                    Reading[] slotsCheck = res.readingsByCell.get(cellId);
                    if (slotsCheck == null) continue;
                }
            }

            Reading[] slots = res.readingsByCell.get(cellId);
            if (slots == null) continue;

            // Skip cells that are missing most of Day 2 (e.g. decommissioned)
            int day2Present = 0;
            double day1Bytes = 0.0;
            double day2Bytes = 0.0;
            long day1RrcSum = 0;
            long day2RrcSum = 0;
            int day1Count = 0;

            for (int t = 0; t < Config.DAY2_START_INTERVAL; t++) {
                Reading r1 = slots[t];
                if (r1 != null) {
                    day1Count++;
                    day1Bytes += r1.intervalTrafficBytes;
                    day1RrcSum += r1.rrcConn;
                }
            }
            for (int t = Config.DAY2_START_INTERVAL; t < Config.TOTAL_INTERVALS; t++) {
                Reading r2 = slots[t];
                if (r2 != null) {
                    day2Present++;
                    day2Bytes += r2.intervalTrafficBytes;
                    day2RrcSum += r2.rrcConn;
                }
            }

            if (day1Count == 0 || day2Present == 0) continue;

            // Find longest streak on Day 2 where cell is available (availSec > 0)
            // yet carries 0 traffic and 0 RRC users, and count how many matching
            // Day 1 time-of-day slots were busy.
            int bestStreakLen = 0;
            int bestStreakStart = -1;
            int bestStreakEnd = -1;
            int bestDay1BusyOverlap = 0;

            int curStart = -1;
            int curLen = 0;
            int curDay1Busy = 0;
            int totalDay2AvailZero = 0;
            int totalDay1BusyDuringZero = 0;

            for (int t = Config.DAY2_START_INTERVAL; t < Config.TOTAL_INTERVALS; t++) {
                Reading r2 = slots[t];
                Reading r1 = slots[t - Config.DAY2_START_INTERVAL];
                boolean r1Busy = r1 != null && (r1.intervalTrafficBytes > 0 || r1.rrcConn > 0 || r1.callAttempts > 0);

                boolean r2AvailZero = r2 != null
                    && r2.availSec > 0
                    && r2.intervalTrafficBytes == 0.0
                    && r2.rrcConn == 0
                    && r2.callAttempts == 0;

                if (r2AvailZero) {
                    totalDay2AvailZero++;
                    if (r1Busy) totalDay1BusyDuringZero++;
                    if (curStart == -1) {
                        curStart = t;
                        curLen = 0;
                        curDay1Busy = 0;
                    }
                    curLen++;
                    if (r1Busy) curDay1Busy++;
                } else {
                    if (curLen > bestStreakLen || (curLen == bestStreakLen && curDay1Busy > bestDay1BusyOverlap)) {
                        bestStreakLen = curLen;
                        bestStreakStart = curStart;
                        bestStreakEnd = t - 1;
                        bestDay1BusyOverlap = curDay1Busy;
                    }
                    curStart = -1;
                    curLen = 0;
                    curDay1Busy = 0;
                }
            }
            if (curLen > bestStreakLen || (curLen == bestStreakLen && curDay1Busy > bestDay1BusyOverlap)) {
                bestStreakLen = curLen;
                bestStreakStart = curStart;
                bestStreakEnd = Config.TOTAL_INTERVALS - 1;
                bestDay1BusyOverlap = curDay1Busy;
            }

            if (bestStreakLen >= Config.SLEEPING_MIN_ZERO_STREAK
                && bestDay1BusyOverlap >= Config.SLEEPING_MIN_DAY1_ACTIVE_INTERVALS) {
                double d1Gb = day1Bytes / Config.BYTES_PER_GB;
                double d2Gb = day2Bytes / Config.BYTES_PER_GB;
                double d1AvgRrc = day1Count > 0 ? (double) day1RrcSum / day1Count : 0.0;
                double d2AvgRrc = day2Present > 0 ? (double) day2RrcSum / day2Present : 0.0;
                String reason = String.format(
                    "Available (avail_sec=300) for %d consecutive intervals (%d..%d) with 0 traffic/RRC, "
                        + "while %d of the same Day-1 time-of-day slots carried traffic (Day1=%.2f GB vs Day2=%.2f GB)",
                    bestStreakLen, bestStreakStart, bestStreakEnd, bestDay1BusyOverlap, d1Gb, d2Gb
                );
                candidates.add(new SleepingCellSuspect(
                    cellId,
                    meta.siteId(),
                    meta.cluster(),
                    meta.vendor(),
                    meta.bandMhz(),
                    bestDay1BusyOverlap,
                    totalDay2AvailZero,
                    bestStreakLen,
                    d1Gb,
                    d2Gb,
                    d1AvgRrc,
                    d2AvgRrc,
                    bestStreakStart,
                    bestStreakEnd,
                    reason
                ));
            }
        }

        candidates.sort(Comparator.comparingInt(SleepingCellSuspect::day1ActiveIntervals).reversed());
        return candidates;
    }

    public static void main(String[] args) throws Exception {
        Path dataDir = Path.of("data");
        PipelineResult res = Pipeline.run(dataDir, 4);

        // 1. Verify edge cases across all readings
        long partialAvail = 0;
        long outOfRangePrb = 0;
        long zeroTrafficAvail = 0;
        for (var e : res.readingsByCell.entrySet()) {
            for (Models.Reading r : e.getValue()) {
                if (r == null) continue;
                if (r.availSec > 0 && r.availSec < 300) partialAvail++;
                if (!Double.isNaN(r.prbPct) && (r.prbPct < 0.0 || r.prbPct > 100.0)) outOfRangePrb++;
                if (r.availSec == 300 && r.intervalTrafficBytes == 0.0) zeroTrafficAvail++;
            }
        }
        System.out.printf("Edge checks: partialAvail(0<x<300)=%d, outOfRangePrb=%d, availZeroTraffic=%d%n",
            partialAvail, outOfRangePrb, zeroTrafficAvail);

        // 2. Print top cells by Day-2 available-zero-traffic overlapping Day-1 busy slots
        record CandSummary(String cellId, String status, int day1BusyOverlap, int longestStreak,
                           int startIdx, int endIdx, double d1Gb, double d2Gb) {}
        List<CandSummary> top = new ArrayList<>();
        for (var e : res.cells.entrySet()) {
            Models.Reading[] slots = res.readingsByCell.get(e.getKey());
            if (slots == null) continue;
            double d1 = 0, d2 = 0;
            int bestLen = 0, bestOverlap = 0, bestS = -1, bestE = -1;
            int curS = -1, curLen = 0, curOv = 0;
            for (int t = 0; t < Config.DAY2_START_INTERVAL; t++) {
                if (slots[t] != null) d1 += slots[t].intervalTrafficBytes;
            }
            for (int t = Config.DAY2_START_INTERVAL; t < Config.TOTAL_INTERVALS; t++) {
                Models.Reading r2 = slots[t];
                Models.Reading r1 = slots[t - Config.DAY2_START_INTERVAL];
                if (r2 != null) d2 += r2.intervalTrafficBytes;
                boolean r1Busy = r1 != null && (r1.intervalTrafficBytes > 0 || r1.rrcConn > 0);
                boolean r2Zero = r2 != null && r2.availSec > 0 && r2.intervalTrafficBytes == 0.0;
                if (r2Zero) {
                    if (curS == -1) { curS = t; curLen = 0; curOv = 0; }
                    curLen++;
                    if (r1Busy) curOv++;
                } else {
                    if (curOv > bestOverlap || (curOv == bestOverlap && curLen > bestLen)) {
                        bestOverlap = curOv; bestLen = curLen; bestS = curS; bestE = t - 1;
                    }
                    curS = -1; curLen = 0; curOv = 0;
                }
            }
            if (curOv > bestOverlap || (curOv == bestOverlap && curLen > bestLen)) {
                bestOverlap = curOv; bestLen = curLen; bestS = curS; bestE = Config.TOTAL_INTERVALS - 1;
            }
            top.add(new CandSummary(e.getKey(), e.getValue().status(), bestOverlap, bestLen, bestS, bestE,
                d1 / Config.BYTES_PER_GB, d2 / Config.BYTES_PER_GB));
        }
        top.sort(Comparator.comparingInt(CandSummary::day1BusyOverlap)
            .thenComparingInt(CandSummary::longestStreak).reversed());

        System.out.println("\nTop 20 Day-2 zero-traffic streaks vs Day-1 busy overlap:");
        for (int i = 0; i < Math.min(20, top.size()); i++) {
            CandSummary c = top.get(i);
            System.out.printf("  %2d. %-10s %-14s d1BusyOverlap=%3d streak=%3d (%3d..%3d) d1=%.2f GB d2=%.2f GB%n",
                i + 1, c.cellId(), c.status(), c.day1BusyOverlap(), c.longestStreak(),
                c.startIdx(), c.endIdx(), c.d1Gb(), c.d2Gb());
        }

        List<SleepingCellSuspect> suspects = detect(res, true);
        System.out.println("\nDetected suspects (" + suspects.size() + "):");
        for (SleepingCellSuspect s : suspects) {
            System.out.println("  " + s.cellId() + " -> " + s.reason());
        }
    }
}

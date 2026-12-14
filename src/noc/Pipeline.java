package noc;

import noc.Models.CellMeta;
import noc.Models.Incident;
import noc.Models.MaintenanceWindow;
import noc.Models.PipelineSummary;
import noc.Models.Reading;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * Streaming, multi-worker KPI pipeline.
 *
 * Streams kpi_5min.csv line-by-line, sharding rows by site_id into N independent
 * worker queues so each site's cells are processed with zero lock contention.
 * Supports incremental late-feed application (applyLateFeed) without re-reading
 * the full 5-minute feed.
 */
public final class Pipeline {

    private static final int BATCH_SIZE = 128;
    private static final int QUEUE_CAPACITY = 256;
    private static final List<String> POISON = Collections.emptyList();

    public static final class PipelineResult {
        public final PipelineSummary summary;
        public final Map<String, CellMeta> cells;
        public final Map<String, Reading[]> readingsByCell;
        public final List<Incident> incidents;
        public final Map<String, List<MaintenanceWindow>> maintenanceBySite;

        public PipelineResult(
            PipelineSummary summary,
            Map<String, CellMeta> cells,
            Map<String, Reading[]> readingsByCell,
            List<Incident> incidents,
            Map<String, List<MaintenanceWindow>> maintenanceBySite
        ) {
            this.summary = summary;
            this.cells = cells;
            this.readingsByCell = readingsByCell;
            this.incidents = incidents;
            this.maintenanceBySite = maintenanceBySite;
        }
    }

    private record CellMetrics(double trafficBytes, double prbSum, long validPrbCount) {}

    private static final class CellOutageSpan {
        final String cellId;
        final int startInterval;
        final int endInterval; // inclusive

        CellOutageSpan(String cellId, int startInterval, int endInterval) {
            this.cellId = cellId;
            this.startInterval = startInterval;
            this.endInterval = endInterval;
        }
    }

    private enum IngestStatus { IGNORED, ADDED, REPLACED, DROPPED_OLDER }

    private record IngestOutcome(IngestStatus status, String cellId) {}

    private static final class Worker implements Runnable {
        private final BlockingQueue<List<String>> queue;
        private final Map<String, CellMeta> cells;
        private final Map<String, List<MaintenanceWindow>> maintenanceBySite;
        private final int minConsecutiveDown;
        private final Map<String, Reading[]> readingsByCell = new HashMap<>();

        long rawRows = 0;
        long cleanReadings = 0;
        long duplicatesDropped = 0;
        double totalTrafficBytes = 0.0;
        double prbSum = 0.0;
        long validPrbCount = 0;
        final List<Incident> incidents = new ArrayList<>();
        Throwable error = null;

        Worker(
            BlockingQueue<List<String>> queue,
            Map<String, CellMeta> cells,
            Map<String, List<MaintenanceWindow>> maintenanceBySite,
            int minConsecutiveDown
        ) {
            this.queue = queue;
            this.cells = cells;
            this.maintenanceBySite = maintenanceBySite;
            this.minConsecutiveDown = minConsecutiveDown;
        }

        @Override
        public void run() {
            try {
                ingestLoop();
                computeSiteMetrics();
            } catch (Throwable t) {
                this.error = t;
            }
        }

        private void ingestLoop() throws InterruptedException {
            long feedStartSec = Config.FEED_START.getEpochSecond();
            while (true) {
                List<String> batch = queue.take();
                if (batch == POISON) {
                    break;
                }
                for (int i = 0; i < batch.size(); i++) {
                    String line = batch.get(i);
                    rawRows++;
                    IngestOutcome out = ingestLine(line, feedStartSec, cells, readingsByCell);
                    if (out.status() == IngestStatus.ADDED) {
                        cleanReadings++;
                    } else if (out.status() == IngestStatus.REPLACED || out.status() == IngestStatus.DROPPED_OLDER) {
                        duplicatesDropped++;
                    }
                }
            }
        }

        private void computeSiteMetrics() {
            Map<String, List<String>> cellsBySite = groupCellsBySite(readingsByCell.keySet(), cells);
            long feedStartSec = Config.FEED_START.getEpochSecond();

            for (var entry : cellsBySite.entrySet()) {
                String siteId = entry.getKey();
                List<String> siteCells = entry.getValue();
                Collections.sort(siteCells);
                String cluster = cells.get(siteCells.get(0)).cluster();

                for (String cellId : siteCells) {
                    CellMetrics m = recomputeCellTrafficAndPrb(readingsByCell.get(cellId));
                    totalTrafficBytes += m.trafficBytes();
                    prbSum += m.prbSum();
                    validPrbCount += m.validPrbCount();
                }

                List<MaintenanceWindow> windows = maintenanceBySite.getOrDefault(siteId, List.of());
                collectSiteIncidents(
                    siteId, cluster, siteCells, readingsByCell, windows, minConsecutiveDown, feedStartSec, incidents
                );
            }
        }
    }

    private static IngestOutcome ingestLine(
        String line,
        long feedStartSec,
        Map<String, CellMeta> cells,
        Map<String, Reading[]> readingsByCell
    ) {
        String[] p = line.split(",", -1);
        long seq = Long.parseLong(p[0]);
        long tsSec = Instant.parse(p[1]).getEpochSecond();
        int intervalIdx = (int) ((tsSec - feedStartSec) / Config.INTERVAL_SECONDS);
        if (intervalIdx < 0 || intervalIdx >= Config.TOTAL_INTERVALS) {
            return new IngestOutcome(IngestStatus.IGNORED, null);
        }

        String cellId = p[2];
        CellMeta meta = cells.get(cellId);
        if (meta == null) {
            return new IngestOutcome(IngestStatus.IGNORED, null);
        }

        double prbPct = Double.NaN;
        if (!p[4].isBlank()) {
            double rawPrb = Double.parseDouble(p[4]);
            prbPct = Config.PRB_RATIO_VENDORS.contains(meta.vendor())
                ? rawPrb * 100.0
                : rawPrb;
        }

        Reading[] slots = readingsByCell.computeIfAbsent(
            cellId, k -> new Reading[Config.TOTAL_INTERVALS]
        );
        Reading existing = slots[intervalIdx];
        IngestStatus status = IngestStatus.ADDED;
        if (existing != null) {
            if (seq <= existing.ingestSeq) {
                return new IngestOutcome(IngestStatus.DROPPED_OLDER, cellId); // R1: highest ingest_seq wins
            }
            status = IngestStatus.REPLACED;
        }

        Reading r = new Reading();
        r.ingestSeq = seq;
        r.intervalIdx = intervalIdx;
        r.dlBytesTotal = Long.parseLong(p[3]);
        r.prbPct = prbPct;
        r.rrcConn = Integer.parseInt(p[5]);
        r.dropCalls = Integer.parseInt(p[6]);
        r.callAttempts = Integer.parseInt(p[7]);
        r.availSec = Integer.parseInt(p[8]);
        slots[intervalIdx] = r;
        return new IngestOutcome(status, cellId);
    }

    private static CellMetrics recomputeCellTrafficAndPrb(Reading[] slots) {
        if (slots == null) {
            return new CellMetrics(0.0, 0.0, 0);
        }
        long prevDl = -1L;
        double cellTraffic = 0.0;
        double cellPrbSum = 0.0;
        long cellValidPrb = 0;

        for (int t = 0; t < Config.TOTAL_INTERVALS; t++) {
            Reading r = slots[t];
            if (r == null) continue;

            // R3: traffic delta in time order
            if (prevDl < 0) {
                r.intervalTrafficBytes = 0.0;
            } else if (r.dlBytesTotal >= prevDl) {
                r.intervalTrafficBytes = (double) (r.dlBytesTotal - prevDl);
            } else {
                r.intervalTrafficBytes = (double) r.dlBytesTotal; // counter restarted
            }
            prevDl = r.dlBytesTotal;
            cellTraffic += r.intervalTrafficBytes;

            // R7: PRB average excludes empty values
            if (!Double.isNaN(r.prbPct)
                && r.prbPct >= Config.PRB_MIN
                && r.prbPct <= Config.PRB_MAX) {
                cellPrbSum += r.prbPct;
                cellValidPrb++;
            }
        }
        return new CellMetrics(cellTraffic, cellPrbSum, cellValidPrb);
    }

    private static CellMetrics summarizeExistingCell(Reading[] slots) {
        if (slots == null) {
            return new CellMetrics(0.0, 0.0, 0);
        }
        double cellTraffic = 0.0;
        double cellPrbSum = 0.0;
        long cellValidPrb = 0;
        for (int t = 0; t < Config.TOTAL_INTERVALS; t++) {
            Reading r = slots[t];
            if (r == null) continue;
            cellTraffic += r.intervalTrafficBytes;
            if (!Double.isNaN(r.prbPct)
                && r.prbPct >= Config.PRB_MIN
                && r.prbPct <= Config.PRB_MAX) {
                cellPrbSum += r.prbPct;
                cellValidPrb++;
            }
        }
        return new CellMetrics(cellTraffic, cellPrbSum, cellValidPrb);
    }

    private static Map<String, List<String>> groupCellsBySite(
        Set<String> cellIds,
        Map<String, CellMeta> cells
    ) {
        Map<String, List<String>> cellsBySite = new TreeMap<>();
        for (String cellId : cellIds) {
            CellMeta meta = cells.get(cellId);
            if (meta != null) {
                cellsBySite.computeIfAbsent(meta.siteId(), k -> new ArrayList<>()).add(cellId);
            }
        }
        return cellsBySite;
    }

    private static void collectSiteIncidents(
        String siteId,
        String cluster,
        List<String> siteCells,
        Map<String, Reading[]> readingsByCell,
        List<MaintenanceWindow> windows,
        int minConsecutiveDown,
        long feedStartSec,
        List<Incident> outIncidents
    ) {
        List<CellOutageSpan> spans = new ArrayList<>();
        for (String cellId : siteCells) {
            Reading[] slots = readingsByCell.get(cellId);
            if (slots == null) continue;
            int downRunStart = -1;

            for (int t = 0; t < Config.TOTAL_INTERVALS; t++) {
                Reading r = slots[t];
                if (r == null) {
                    // R4: missing row is not down and breaks consecutive down streak
                    if (downRunStart != -1) {
                        if (t - downRunStart >= minConsecutiveDown) {
                            spans.add(new CellOutageSpan(cellId, downRunStart, t - 1));
                        }
                        downRunStart = -1;
                    }
                    continue;
                }

                if (r.availSec == Config.DOWN_AVAIL_SEC) {
                    if (downRunStart == -1) downRunStart = t;
                } else {
                    if (downRunStart != -1) {
                        if (t - downRunStart >= minConsecutiveDown) {
                            spans.add(new CellOutageSpan(cellId, downRunStart, t - 1));
                        }
                        downRunStart = -1;
                    }
                }
            }

            if (downRunStart != -1 && Config.TOTAL_INTERVALS - downRunStart >= minConsecutiveDown) {
                spans.add(new CellOutageSpan(cellId, downRunStart, Config.TOTAL_INTERVALS - 1));
            }
        }

        if (spans.isEmpty()) return;

        spans.sort(Comparator.comparingInt((CellOutageSpan s) -> s.startInterval)
            .thenComparingInt(s -> s.endInterval));

        int curStart = spans.get(0).startInterval;
        int curEnd = spans.get(0).endInterval;
        Set<String> curCells = new LinkedHashSet<>();
        curCells.add(spans.get(0).cellId);

        for (int i = 1; i < spans.size(); i++) {
            CellOutageSpan s = spans.get(i);
            boolean overlaps = Config.MERGE_OVERLAPPING_SITE_INCIDENTS && s.startInterval <= curEnd;
            if (overlaps) {
                if (s.endInterval > curEnd) curEnd = s.endInterval;
                curCells.add(s.cellId);
            } else {
                outIncidents.add(buildIncident(
                    siteId, cluster, curCells, curStart, curEnd, feedStartSec, windows
                ));
                curStart = s.startInterval;
                curEnd = s.endInterval;
                curCells = new LinkedHashSet<>();
                curCells.add(s.cellId);
            }
        }
        outIncidents.add(buildIncident(
            siteId, cluster, curCells, curStart, curEnd, feedStartSec, windows
        ));
    }

    private static Incident buildIncident(
        String siteId,
        String cluster,
        Set<String> cellIds,
        int startIdx,
        int endIdx,
        long feedStartSec,
        List<MaintenanceWindow> windows
    ) {
        Instant startUtc = Instant.ofEpochSecond(feedStartSec + (long) startIdx * Config.INTERVAL_SECONDS);
        Instant endUtc = Instant.ofEpochSecond(feedStartSec + (long) (endIdx + 1) * Config.INTERVAL_SECONDS);
        int durationMinutes = (endIdx - startIdx + 1) * (Config.INTERVAL_SECONDS / 60);

        String matchedTicket = null;
        for (MaintenanceWindow w : windows) {
            if (!startUtc.isBefore(w.startUtc()) && !endUtc.isAfter(w.endUtc())) {
                matchedTicket = w.ticket();
                break;
            }
        }
        boolean planned = matchedTicket != null;

        return new Incident(
            siteId + "-" + startIdx,
            siteId,
            cluster,
            List.copyOf(cellIds),
            startIdx,
            endIdx,
            startUtc,
            endUtc,
            durationMinutes,
            planned,
            matchedTicket
        );
    }

    public static PipelineResult run(Path dataDir, int numWorkers) throws IOException, InterruptedException {
        return run(dataDir, numWorkers, Config.INCIDENT_MIN_CONSECUTIVE);
    }

    public static PipelineResult run(
        Path dataDir,
        int numWorkers,
        int minConsecutiveDown
    ) throws IOException, InterruptedException {
        if (numWorkers < 1) {
            throw new IllegalArgumentException("numWorkers must be >= 1");
        }

        Map<String, CellMeta> cells = CsvLoader.loadCells(dataDir.resolve("cells.csv"));
        Map<String, List<MaintenanceWindow>> maintenanceBySite =
            CsvLoader.loadMaintenance(dataDir.resolve("maintenance.csv"));

        long t0 = System.nanoTime();

        @SuppressWarnings("unchecked")
        BlockingQueue<List<String>>[] queues = new BlockingQueue[numWorkers];
        Worker[] workers = new Worker[numWorkers];
        Thread[] threads = new Thread[numWorkers];

        for (int w = 0; w < numWorkers; w++) {
            queues[w] = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
            workers[w] = new Worker(queues[w], cells, maintenanceBySite, minConsecutiveDown);
            threads[w] = new Thread(workers[w], "kpi-worker-" + w);
            threads[w].start();
        }

        @SuppressWarnings("unchecked")
        List<String>[] batches = new List[numWorkers];
        for (int w = 0; w < numWorkers; w++) {
            batches[w] = new ArrayList<>(BATCH_SIZE);
        }

        try (BufferedReader br = Files.newBufferedReader(
            dataDir.resolve("kpi_5min.csv"), StandardCharsets.UTF_8
        )) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;
                String siteId = extractSiteId(line);
                int w = Math.floorMod(siteId.hashCode(), numWorkers);
                batches[w].add(line);
                if (batches[w].size() >= BATCH_SIZE) {
                    queues[w].put(batches[w]);
                    batches[w] = new ArrayList<>(BATCH_SIZE);
                }
            }
        }

        for (int w = 0; w < numWorkers; w++) {
            if (!batches[w].isEmpty()) {
                queues[w].put(batches[w]);
            }
            queues[w].put(POISON);
        }

        for (int w = 0; w < numWorkers; w++) {
            threads[w].join();
            if (workers[w].error != null) {
                throw new RuntimeException("Worker " + w + " failed", workers[w].error);
            }
        }

        long elapsedMs = Math.max(1L, (System.nanoTime() - t0) / 1_000_000L);

        long rawRows = 0;
        long cleanReadings = 0;
        long duplicatesDropped = 0;
        double totalTrafficBytes = 0.0;
        double prbSum = 0.0;
        long validPrbCount = 0;

        Map<String, Reading[]> readingsByCell = new HashMap<>(cells.size() * 2);
        List<Incident> allIncidents = new ArrayList<>();

        for (Worker w : workers) {
            rawRows += w.rawRows;
            cleanReadings += w.cleanReadings;
            duplicatesDropped += w.duplicatesDropped;
            totalTrafficBytes += w.totalTrafficBytes;
            prbSum += w.prbSum;
            validPrbCount += w.validPrbCount;
            readingsByCell.putAll(w.readingsByCell);
            allIncidents.addAll(w.incidents);
        }

        return buildResult(
            rawRows, cleanReadings, duplicatesDropped, totalTrafficBytes, prbSum, validPrbCount,
            elapsedMs, numWorkers, cells, readingsByCell, allIncidents, maintenanceBySite
        );
    }

    /**
     * Applies a late collector CSV (e.g. kpi_late.csv) and a new consecutive-down threshold
     * incrementally in memory WITHOUT re-reading kpi_5min.csv.
     */
    public static PipelineResult applyLateFeed(
        PipelineResult base,
        Path lateCsvPath,
        int minConsecutiveDown
    ) throws IOException {
        long t0 = System.nanoTime();
        long feedStartSec = Config.FEED_START.getEpochSecond();

        // Snapshot pre-change metrics for cells touched by lateCsvPath
        Map<String, CellMetrics> oldMetricsByTouchedCell = new HashMap<>();
        Set<String> touchedCells = new HashSet<>();

        long lateRawRows = 0;
        long lateAdded = 0;
        long lateReplaced = 0;
        long lateDroppedOlder = 0;

        try (BufferedReader br = Files.newBufferedReader(lateCsvPath, StandardCharsets.UTF_8)) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;
                lateRawRows++;
                String cellId = extractCellId(line);
                if (!oldMetricsByTouchedCell.containsKey(cellId)) {
                    oldMetricsByTouchedCell.put(
                        cellId, summarizeExistingCell(base.readingsByCell.get(cellId))
                    );
                }
                IngestOutcome out = ingestLine(line, feedStartSec, base.cells, base.readingsByCell);
                if (out.status() == IngestStatus.ADDED) {
                    lateAdded++;
                    touchedCells.add(out.cellId());
                } else if (out.status() == IngestStatus.REPLACED) {
                    lateReplaced++;
                    touchedCells.add(out.cellId());
                } else if (out.status() == IngestStatus.DROPPED_OLDER) {
                    lateDroppedOlder++;
                }
            }
        }

        double totalTrafficBytes = base.summary.totalTrafficGb() * Config.BYTES_PER_GB;
        double prbSum = base.summary.meanPrbPct() * base.summary.validPrbCount();
        long validPrbCount = base.summary.validPrbCount();

        for (String cellId : touchedCells) {
            CellMetrics oldM = oldMetricsByTouchedCell.get(cellId);
            CellMetrics newM = recomputeCellTrafficAndPrb(base.readingsByCell.get(cellId));
            totalTrafficBytes += (newM.trafficBytes() - oldM.trafficBytes());
            prbSum += (newM.prbSum() - oldM.prbSum());
            validPrbCount += (newM.validPrbCount() - oldM.validPrbCount());
        }

        // Recompute incidents in memory across sites with the updated minConsecutiveDown rule
        List<Incident> updatedIncidents = new ArrayList<>();
        Map<String, List<String>> cellsBySite = groupCellsBySite(base.readingsByCell.keySet(), base.cells);
        for (var entry : cellsBySite.entrySet()) {
            String siteId = entry.getKey();
            List<String> siteCells = entry.getValue();
            Collections.sort(siteCells);
            String cluster = base.cells.get(siteCells.get(0)).cluster();
            List<MaintenanceWindow> windows = base.maintenanceBySite.getOrDefault(siteId, List.of());
            collectSiteIncidents(
                siteId, cluster, siteCells, base.readingsByCell, windows,
                minConsecutiveDown, feedStartSec, updatedIncidents
            );
        }

        long elapsedMs = Math.max(1L, (System.nanoTime() - t0) / 1_000_000L);
        return buildResult(
            base.summary.rawRows() + lateRawRows,
            base.summary.cleanReadings() + lateAdded,
            base.summary.duplicatesDropped() + lateReplaced + lateDroppedOlder,
            totalTrafficBytes,
            prbSum,
            validPrbCount,
            base.summary.elapsedMillis() + elapsedMs,
            base.summary.workers(),
            base.cells,
            base.readingsByCell,
            updatedIncidents,
            base.maintenanceBySite
        );
    }

    private static PipelineResult buildResult(
        long rawRows,
        long cleanReadings,
        long duplicatesDropped,
        double totalTrafficBytes,
        double prbSum,
        long validPrbCount,
        long elapsedMs,
        int numWorkers,
        Map<String, CellMeta> cells,
        Map<String, Reading[]> readingsByCell,
        List<Incident> allIncidents,
        Map<String, List<MaintenanceWindow>> maintenanceBySite
    ) {
        allIncidents.sort(Comparator.comparing(Incident::startUtc).thenComparing(Incident::siteId));

        int planned = 0;
        int unplanned = 0;
        for (Incident inc : allIncidents) {
            if (inc.planned()) planned++;
            else unplanned++;
        }

        double totalTrafficGb = totalTrafficBytes / Config.BYTES_PER_GB;
        double meanPrbPct = validPrbCount > 0 ? prbSum / validPrbCount : 0.0;
        double rowsPerSec = rawRows / (elapsedMs / 1000.0);

        PipelineSummary summary = new PipelineSummary(
            rawRows,
            cleanReadings,
            duplicatesDropped,
            totalTrafficGb,
            allIncidents.size(),
            planned,
            unplanned,
            meanPrbPct,
            validPrbCount,
            elapsedMs,
            rowsPerSec,
            numWorkers
        );

        return new PipelineResult(summary, cells, readingsByCell, allIncidents, maintenanceBySite);
    }

    private static String extractCellId(String line) {
        int c1 = line.indexOf(',');
        int c2 = line.indexOf(',', c1 + 1);
        int c3 = line.indexOf(',', c2 + 1);
        return line.substring(c2 + 1, c3);
    }

    /** Extract site_id prefix from the 3rd CSV column (cell_id = SITE-SECTOR) without full split. */
    private static String extractSiteId(String line) {
        int c1 = line.indexOf(',');
        int c2 = line.indexOf(',', c1 + 1);
        int c3 = line.indexOf(',', c2 + 1);
        int dash = line.indexOf('-', c2 + 1);
        if (dash > c2 && dash < c3) {
            return line.substring(c2 + 1, dash);
        }
        return line.substring(c2 + 1, c3);
    }

    public static void main(String[] args) throws Exception {
        Path dataDir = Path.of("data");
        Path latePath = null;
        int workers = 4;
        int minDown = Config.INCIDENT_MIN_CONSECUTIVE;
        boolean printIncidents = false;

        for (int i = 0; i < args.length; i++) {
            if ("--data".equals(args[i]) && i + 1 < args.length) {
                dataDir = Path.of(args[++i]);
            } else if ("--late".equals(args[i]) && i + 1 < args.length) {
                latePath = Path.of(args[++i]);
            } else if ("--workers".equals(args[i]) && i + 1 < args.length) {
                workers = Integer.parseInt(args[++i]);
            } else if ("--min-down".equals(args[i]) && i + 1 < args.length) {
                minDown = Integer.parseInt(args[++i]);
            } else if ("--incidents".equals(args[i])) {
                printIncidents = true;
            }
        }

        PipelineResult res = run(dataDir, workers, Config.INCIDENT_MIN_CONSECUTIVE);
        if (latePath != null) {
            res = applyLateFeed(res, latePath, minDown);
        } else if (minDown != Config.INCIDENT_MIN_CONSECUTIVE) {
            // Recompute incidents with updated minDown if only threshold changed
            res = applyLateFeed(res, Files.createTempFile("empty", ".csv"), minDown);
        }

        PipelineSummary s = res.summary;
        System.out.printf("Workers             : %d%n", s.workers());
        System.out.printf("Raw rows            : %d%n", s.rawRows());
        System.out.printf("Clean readings      : %d (dups dropped: %d)%n", s.cleanReadings(), s.duplicatesDropped());
        System.out.printf("Total traffic       : %.2f GB%n", s.totalTrafficGb());
        System.out.printf("Incidents           : %d total (%d planned, %d unplanned)%n",
            s.totalIncidents(), s.plannedIncidents(), s.unplannedIncidents());
        System.out.printf("Mean PRB %%          : %.2f%% (valid samples: %d)%n",
            s.meanPrbPct(), s.validPrbCount());
        System.out.printf("Elapsed             : %d ms (%.0f rows/sec)%n", s.elapsedMillis(), s.rowsPerSecond());

        if (printIncidents) {
            System.out.println("\nIncidents:");
            for (Incident inc : res.incidents) {
                System.out.printf("  %-14s %-7s %s .. %s (%3dm) planned=%-5s ticket=%-9s cells=%s%n",
                    inc.id(), inc.siteId(), inc.startUtc(), inc.endUtc(),
                    inc.durationMinutes(), inc.planned(), inc.ticket(), inc.cellIds());
            }
        }
    }
}

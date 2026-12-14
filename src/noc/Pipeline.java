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

    private static final class Worker implements Runnable {
        private final BlockingQueue<List<String>> queue;
        private final Map<String, CellMeta> cells;
        private final Map<String, List<MaintenanceWindow>> maintenanceBySite;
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
            Map<String, List<MaintenanceWindow>> maintenanceBySite
        ) {
            this.queue = queue;
            this.cells = cells;
            this.maintenanceBySite = maintenanceBySite;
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
                    processLine(line, feedStartSec);
                }
            }
        }

        private void processLine(String line, long feedStartSec) {
            String[] p = line.split(",", -1);
            long seq = Long.parseLong(p[0]);
            long tsSec = Instant.parse(p[1]).getEpochSecond();
            int intervalIdx = (int) ((tsSec - feedStartSec) / Config.INTERVAL_SECONDS);
            if (intervalIdx < 0 || intervalIdx >= Config.TOTAL_INTERVALS) {
                return;
            }

            String cellId = p[2];
            CellMeta meta = cells.get(cellId);
            if (meta == null) {
                return;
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
            if (existing != null) {
                duplicatesDropped++;
                if (seq <= existing.ingestSeq) {
                    return; // R1: highest ingest_seq wins
                }
            } else {
                cleanReadings++;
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
        }

        private void computeSiteMetrics() {
            // Group worker's cells by siteId so we can merge overlapping incidents per site.
            Map<String, List<String>> cellsBySite = new TreeMap<>();
            for (String cellId : readingsByCell.keySet()) {
                CellMeta meta = cells.get(cellId);
                if (meta != null) {
                    cellsBySite.computeIfAbsent(meta.siteId(), k -> new ArrayList<>()).add(cellId);
                }
            }

            long feedStartSec = Config.FEED_START.getEpochSecond();

            for (var entry : cellsBySite.entrySet()) {
                String siteId = entry.getKey();
                List<String> siteCells = entry.getValue();
                Collections.sort(siteCells);
                List<CellOutageSpan> spans = new ArrayList<>();
                String cluster = cells.get(siteCells.get(0)).cluster();

                for (String cellId : siteCells) {
                    Reading[] slots = readingsByCell.get(cellId);
                    long prevDl = -1L;
                    int downRunStart = -1;

                    for (int t = 0; t < Config.TOTAL_INTERVALS; t++) {
                        Reading r = slots[t];
                        if (r == null) {
                            // R4: missing row is not down and breaks consecutive down streak
                            if (downRunStart != -1) {
                                int len = t - downRunStart;
                                if (len >= Config.INCIDENT_MIN_CONSECUTIVE) {
                                    spans.add(new CellOutageSpan(cellId, downRunStart, t - 1));
                                }
                                downRunStart = -1;
                            }
                            continue;
                        }

                        // R3: traffic delta in time order
                        if (prevDl < 0) {
                            r.intervalTrafficBytes = 0.0;
                        } else if (r.dlBytesTotal >= prevDl) {
                            r.intervalTrafficBytes = (double) (r.dlBytesTotal - prevDl);
                        } else {
                            r.intervalTrafficBytes = (double) r.dlBytesTotal; // counter restarted
                        }
                        prevDl = r.dlBytesTotal;
                        totalTrafficBytes += r.intervalTrafficBytes;

                        // R7: PRB average excludes empty values
                        if (!Double.isNaN(r.prbPct)
                            && r.prbPct >= Config.PRB_MIN
                            && r.prbPct <= Config.PRB_MAX) {
                            prbSum += r.prbPct;
                            validPrbCount++;
                        }

                        // R4 & R5: down detection (avail_sec == 0)
                        if (r.availSec == Config.DOWN_AVAIL_SEC) {
                            if (downRunStart == -1) {
                                downRunStart = t;
                            }
                        } else {
                            if (downRunStart != -1) {
                                int len = t - downRunStart;
                                if (len >= Config.INCIDENT_MIN_CONSECUTIVE) {
                                    spans.add(new CellOutageSpan(cellId, downRunStart, t - 1));
                                }
                                downRunStart = -1;
                            }
                        }
                    }

                    if (downRunStart != -1) {
                        int len = Config.TOTAL_INTERVALS - downRunStart;
                        if (len >= Config.INCIDENT_MIN_CONSECUTIVE) {
                            spans.add(new CellOutageSpan(cellId, downRunStart, Config.TOTAL_INTERVALS - 1));
                        }
                    }
                }

                if (!spans.isEmpty()) {
                    mergeSiteIncidents(siteId, cluster, spans, feedStartSec);
                }
            }
        }

        private void mergeSiteIncidents(
            String siteId,
            String cluster,
            List<CellOutageSpan> spans,
            long feedStartSec
        ) {
            spans.sort(Comparator.comparingInt((CellOutageSpan s) -> s.startInterval)
                .thenComparingInt(s -> s.endInterval));

            List<MaintenanceWindow> windows = maintenanceBySite.getOrDefault(siteId, List.of());

            int curStart = spans.get(0).startInterval;
            int curEnd = spans.get(0).endInterval;
            Set<String> curCells = new LinkedHashSet<>();
            curCells.add(spans.get(0).cellId);

            for (int i = 1; i < spans.size(); i++) {
                CellOutageSpan s = spans.get(i);
                boolean overlaps = Config.MERGE_OVERLAPPING_SITE_INCIDENTS && s.startInterval <= curEnd;
                if (overlaps) {
                    if (s.endInterval > curEnd) {
                        curEnd = s.endInterval;
                    }
                    curCells.add(s.cellId);
                } else {
                    incidents.add(buildIncident(
                        siteId, cluster, curCells, curStart, curEnd, feedStartSec, windows
                    ));
                    curStart = s.startInterval;
                    curEnd = s.endInterval;
                    curCells = new LinkedHashSet<>();
                    curCells.add(s.cellId);
                }
            }
            incidents.add(buildIncident(
                siteId, cluster, curCells, curStart, curEnd, feedStartSec, windows
            ));
        }

        private Incident buildIncident(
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
                // R6: incident falls fully inside a maintenance window for its site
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
    }

    public static PipelineResult run(Path dataDir, int numWorkers) throws IOException, InterruptedException {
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
            workers[w] = new Worker(queues[w], cells, maintenanceBySite);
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
        int workers = 4;
        boolean printIncidents = false;
        for (int i = 0; i < args.length; i++) {
            if ("--data".equals(args[i]) && i + 1 < args.length) {
                dataDir = Path.of(args[++i]);
            } else if ("--workers".equals(args[i]) && i + 1 < args.length) {
                workers = Integer.parseInt(args[++i]);
            } else if ("--incidents".equals(args[i])) {
                printIncidents = true;
            }
        }

        PipelineResult res = run(dataDir, workers);
        PipelineSummary s = res.summary;
        System.out.printf("Workers             : %d%n", s.workers());
        System.out.printf("Raw rows            : %d%n", s.rawRows());
        System.out.printf("Clean readings [A1] : %d (dups dropped: %d)%n", s.cleanReadings(), s.duplicatesDropped());
        System.out.printf("Total traffic  [A2] : %.2f GB%n", s.totalTrafficGb());
        System.out.printf("Incidents           : %d total (%d planned, %d unplanned [A3])%n",
            s.totalIncidents(), s.plannedIncidents(), s.unplannedIncidents());
        System.out.printf("Mean PRB %%     [A4] : %.2f%% (valid samples: %d)%n",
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

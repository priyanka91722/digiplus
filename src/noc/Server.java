package noc;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import noc.Models.CellMeta;
import noc.Models.Incident;
import noc.Models.MaintenanceWindow;
import noc.Models.PipelineSummary;
import noc.Models.Reading;
import noc.Models.SleepingCellSuspect;
import noc.Pipeline.PipelineResult;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;

/**
 * Lightweight JDK HttpServer serving the Operations Console UI and JSON API.
 * Every JSON API response is routed through sendApiJson so "handover_ref": "NOC-5845"
 * is guaranteed on every document.
 */
public final class Server {

    private final PipelineResult result;
    private final List<SleepingCellSuspect> suspects;
    private final Path webDir;
    private final boolean lateApplied;
    private final int minConsecutiveDown;
    private final Map<String, SleepingCellSuspect> suspectById = new HashMap<>();

    public Server(
        PipelineResult result,
        List<SleepingCellSuspect> suspects,
        Path webDir,
        boolean lateApplied,
        int minConsecutiveDown
    ) {
        this.result = result;
        this.suspects = suspects;
        this.webDir = webDir;
        this.lateApplied = lateApplied;
        this.minConsecutiveDown = minConsecutiveDown;
        for (SleepingCellSuspect s : suspects) {
            suspectById.put(s.cellId(), s);
        }
    }

    public void start(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.setExecutor(Executors.newFixedThreadPool(4));

        server.createContext("/api/summary", this::handleSummary);
        server.createContext("/api/incidents", this::handleIncidents);
        server.createContext("/api/grid", this::handleGrid);
        server.createContext("/api/sleeping-cells", this::handleSleepingCells);
        server.createContext("/api/cell", this::handleCellDetail);
        server.createContext("/", this::handleStatic);

        server.start();
        System.out.println("NOC Handover Console listening on http://127.0.0.1:" + port);
    }

    private void handleSummary(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendApiJson(ex, 405, "\"error\":\"method_not_allowed\"");
            return;
        }
        PipelineSummary s = result.summary;
        String vendorJson = buildVendorStatsJson();
        String fields = String.format(
            Locale.ROOT,
            "\"raw_rows\":%d,"
                + "\"clean_readings\":%d,"
                + "\"duplicates_dropped\":%d,"
                + "\"total_traffic_gb\":%.2f,"
                + "\"total_incidents\":%d,"
                + "\"planned_incidents\":%d,"
                + "\"unplanned_incidents\":%d,"
                + "\"mean_prb_pct\":%.2f,"
                + "\"valid_prb_count\":%d,"
                + "\"sleeping_cells\":%s,"
                + "\"sleeping_cell_count\":%d,"
                + "\"workers\":%d,"
                + "\"elapsed_ms\":%d,"
                + "\"rows_per_sec\":%.0f,"
                + "\"late_feed_applied\":%s,"
                + "\"min_consecutive_down\":%d,"
                + "\"vendor_stats\":%s,"
                + "\"feed_start_utc\":%s,"
                + "\"total_intervals\":%d,"
                + "\"day2_start_interval\":%d",
            s.rawRows(),
            s.cleanReadings(),
            s.duplicatesDropped(),
            s.totalTrafficGb(),
            s.totalIncidents(),
            s.plannedIncidents(),
            s.unplannedIncidents(),
            s.meanPrbPct(),
            s.validPrbCount(),
            Json.stringArray(suspects.stream().map(SleepingCellSuspect::cellId).toList()),
            suspects.size(),
            s.workers(),
            s.elapsedMillis(),
            s.rowsPerSecond(),
            lateApplied,
            minConsecutiveDown,
            vendorJson,
            Json.escape(Config.FEED_START.toString()),
            Config.TOTAL_INTERVALS,
            Config.DAY2_START_INTERVAL
        );
        sendApiJson(ex, 200, fields);
    }

    private String buildVendorStatsJson() {
        final class Agg {
            int cells = 0;
            double trafficBytes = 0.0;
            double prbSum = 0.0;
            long prbCount = 0;
        }
        Map<String, Agg> byVendor = new TreeMap<>();
        for (CellMeta meta : result.cells.values()) {
            Agg agg = byVendor.computeIfAbsent(meta.vendor(), k -> new Agg());
            agg.cells++;
            Reading[] slots = result.readingsByCell.get(meta.cellId());
            if (slots == null) continue;
            for (Reading r : slots) {
                if (r == null) continue;
                agg.trafficBytes += r.intervalTrafficBytes;
                if (!Double.isNaN(r.prbPct) && r.prbPct >= Config.PRB_MIN && r.prbPct <= Config.PRB_MAX) {
                    agg.prbSum += r.prbPct;
                    agg.prbCount++;
                }
            }
        }

        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (var e : byVendor.entrySet()) {
            if (!first) sb.append(',');
            first = false;
            Agg a = e.getValue();
            double meanPrb = a.prbCount > 0 ? a.prbSum / a.prbCount : 0.0;
            sb.append(String.format(
                Locale.ROOT,
                "{\"vendor\":%s,\"cell_count\":%d,\"traffic_gb\":%.2f,\"mean_prb_pct\":%.2f,\"ratio_normalized\":%s}",
                Json.escape(e.getKey()),
                a.cells,
                a.trafficBytes / Config.BYTES_PER_GB,
                meanPrb,
                Config.PRB_RATIO_VENDORS.contains(e.getKey())
            ));
        }
        sb.append(']');
        return sb.toString();
    }

    private void handleIncidents(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendApiJson(ex, 405, "\"error\":\"method_not_allowed\"");
            return;
        }
        StringBuilder incArr = new StringBuilder("[");
        for (int i = 0; i < result.incidents.size(); i++) {
            Incident inc = result.incidents.get(i);
            if (i > 0) incArr.append(',');
            incArr.append('{')
                .append("\"id\":").append(Json.escape(inc.id())).append(',')
                .append("\"site_id\":").append(Json.escape(inc.siteId())).append(',')
                .append("\"cluster\":").append(Json.escape(inc.cluster())).append(',')
                .append("\"cell_ids\":").append(Json.stringArray(inc.cellIds())).append(',')
                .append("\"start_interval\":").append(inc.startInterval()).append(',')
                .append("\"end_interval\":").append(inc.endInterval()).append(',')
                .append("\"start_utc\":").append(Json.escape(inc.startUtc().toString())).append(',')
                .append("\"end_utc\":").append(Json.escape(inc.endUtc().toString())).append(',')
                .append("\"duration_minutes\":").append(inc.durationMinutes()).append(',')
                .append("\"planned\":").append(inc.planned()).append(',')
                .append("\"ticket\":").append(Json.escape(inc.ticket()))
                .append('}');
        }
        incArr.append(']');

        List<MaintenanceWindow> allWindows = new ArrayList<>();
        for (List<MaintenanceWindow> list : result.maintenanceBySite.values()) {
            allWindows.addAll(list);
        }
        allWindows.sort(Comparator.comparing(MaintenanceWindow::startUtc).thenComparing(MaintenanceWindow::siteId));

        StringBuilder winArr = new StringBuilder("[");
        for (int i = 0; i < allWindows.size(); i++) {
            MaintenanceWindow w = allWindows.get(i);
            if (i > 0) winArr.append(',');
            winArr.append('{')
                .append("\"ticket\":").append(Json.escape(w.ticket())).append(',')
                .append("\"site_id\":").append(Json.escape(w.siteId())).append(',')
                .append("\"activity\":").append(Json.escape(w.activity())).append(',')
                .append("\"start_utc\":").append(Json.escape(w.startUtc().toString())).append(',')
                .append("\"end_utc\":").append(Json.escape(w.endUtc().toString()))
                .append('}');
        }
        winArr.append(']');

        sendApiJson(ex, 200, "\"incidents\":" + incArr + ",\"maintenance_windows\":" + winArr);
    }

    private void handleGrid(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendApiJson(ex, 405, "\"error\":\"method_not_allowed\"");
            return;
        }

        List<CellMeta> sortedCells = new ArrayList<>(result.cells.values());
        sortedCells.sort(Comparator.comparing(CellMeta::cluster)
            .thenComparing(CellMeta::siteId)
            .thenComparing(CellMeta::cellId));

        long feedStartSec = Config.FEED_START.getEpochSecond();
        StringBuilder cellsArr = new StringBuilder("[");
        for (int i = 0; i < sortedCells.size(); i++) {
            CellMeta meta = sortedCells.get(i);
            if (i > 0) cellsArr.append(',');

            Reading[] slots = result.readingsByCell.get(meta.cellId());
            SleepingCellSuspect suspect = suspectById.get(meta.cellId());
            char[] timeline = new char[Config.TOTAL_INTERVALS];

            for (int t = 0; t < Config.TOTAL_INTERVALS; t++) {
                Instant slotTs = Instant.ofEpochSecond(feedStartSec + (long) t * Config.INTERVAL_SECONDS);
                if (meta.decommissionedAt() != null && !slotTs.isBefore(meta.decommissionedAt())) {
                    timeline[t] = 'X';
                    continue;
                }
                Reading r = slots == null ? null : slots[t];
                if (r == null) {
                    timeline[t] = 'M';
                } else if (r.availSec == Config.DOWN_AVAIL_SEC) {
                    timeline[t] = 'D';
                } else if (suspect != null && t >= suspect.affectedStartInterval() && t <= suspect.affectedEndInterval()) {
                    timeline[t] = 'S';
                } else if (r.availSec < 300) {
                    timeline[t] = 'P';
                } else {
                    timeline[t] = 'A';
                }
            }

            cellsArr.append('{')
                .append("\"cell_id\":").append(Json.escape(meta.cellId())).append(',')
                .append("\"site_id\":").append(Json.escape(meta.siteId())).append(',')
                .append("\"cluster\":").append(Json.escape(meta.cluster())).append(',')
                .append("\"vendor\":").append(Json.escape(meta.vendor())).append(',')
                .append("\"band_mhz\":").append(meta.bandMhz()).append(',')
                .append("\"status\":").append(Json.escape(meta.status())).append(',')
                .append("\"timeline\":").append(Json.escape(new String(timeline)))
                .append('}');
        }
        cellsArr.append(']');

        sendApiJson(ex, 200, "\"total_intervals\":" + Config.TOTAL_INTERVALS + ",\"cells\":" + cellsArr);
    }

    private void handleSleepingCells(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendApiJson(ex, 405, "\"error\":\"method_not_allowed\"");
            return;
        }

        StringBuilder arr = new StringBuilder("[");
        for (int i = 0; i < suspects.size(); i++) {
            SleepingCellSuspect s = suspects.get(i);
            if (i > 0) arr.append(',');

            Reading[] slots = result.readingsByCell.get(s.cellId());
            StringBuilder d1Hourly = new StringBuilder("[");
            StringBuilder d2Hourly = new StringBuilder("[");
            for (int h = 0; h < 24; h++) {
                double sum1 = 0;
                double sum2 = 0;
                for (int k = 0; k < 12; k++) {
                    Reading r1 = slots[h * 12 + k];
                    Reading r2 = slots[Config.DAY2_START_INTERVAL + h * 12 + k];
                    if (r1 != null) sum1 += r1.intervalTrafficBytes / 1_000_000.0;
                    if (r2 != null) sum2 += r2.intervalTrafficBytes / 1_000_000.0;
                }
                if (h > 0) {
                    d1Hourly.append(',');
                    d2Hourly.append(',');
                }
                d1Hourly.append(String.format(Locale.ROOT, "%.2f", sum1));
                d2Hourly.append(String.format(Locale.ROOT, "%.2f", sum2));
            }
            d1Hourly.append(']');
            d2Hourly.append(']');

            arr.append(String.format(
                Locale.ROOT,
                "{\"cell_id\":%s,\"site_id\":%s,\"cluster\":%s,\"vendor\":%s,\"band_mhz\":%d,"
                    + "\"day1_active_overlap\":%d,\"day2_avail_zero_intervals\":%d,\"longest_streak\":%d,"
                    + "\"affected_start_interval\":%d,\"affected_end_interval\":%d,"
                    + "\"day1_traffic_gb\":%.2f,\"day2_traffic_gb\":%.2f,"
                    + "\"day1_avg_rrc\":%.2f,\"day2_avg_rrc\":%.2f,"
                    + "\"day1_hourly_mb\":%s,\"day2_hourly_mb\":%s,"
                    + "\"reason\":%s}",
                Json.escape(s.cellId()),
                Json.escape(s.siteId()),
                Json.escape(s.cluster()),
                Json.escape(s.vendor()),
                s.bandMhz(),
                s.day1ActiveIntervals(),
                s.day2AvailableZeroTrafficIntervals(),
                s.longestZeroStreakIntervals(),
                s.affectedStartInterval(),
                s.affectedEndInterval(),
                s.day1TrafficGb(),
                s.day2TrafficGb(),
                s.day1AvgRrc(),
                s.day2AvgRrc(),
                d1Hourly,
                d2Hourly,
                Json.escape(s.reason())
            ));
        }
        arr.append(']');

        sendApiJson(ex, 200, "\"suspects\":" + arr);
    }

    private void handleCellDetail(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendApiJson(ex, 405, "\"error\":\"method_not_allowed\"");
            return;
        }
        String query = ex.getRequestURI().getRawQuery();
        String cellId = null;
        if (query != null) {
            for (String param : query.split("&")) {
                String[] kv = param.split("=", 2);
                if (kv.length == 2 && "id".equals(kv[0])) {
                    cellId = URLDecoder.decode(kv[1], StandardCharsets.UTF_8);
                }
            }
        }
        if (cellId == null || !result.cells.containsKey(cellId)) {
            sendApiJson(ex, 404, "\"error\":\"cell_not_found\"");
            return;
        }

        CellMeta meta = result.cells.get(cellId);
        Reading[] slots = result.readingsByCell.get(cellId);
        StringBuilder d1Mb = new StringBuilder("[");
        StringBuilder d2Mb = new StringBuilder("[");
        StringBuilder avail2 = new StringBuilder("[");
        for (int k = 0; k < Config.DAY2_START_INTERVAL; k++) {
            if (k > 0) {
                d1Mb.append(',');
                d2Mb.append(',');
                avail2.append(',');
            }
            Reading r1 = slots == null ? null : slots[k];
            Reading r2 = slots == null ? null : slots[Config.DAY2_START_INTERVAL + k];
            d1Mb.append(r1 == null ? "null" : String.format(Locale.ROOT, "%.2f", r1.intervalTrafficBytes / 1_000_000.0));
            d2Mb.append(r2 == null ? "null" : String.format(Locale.ROOT, "%.2f", r2.intervalTrafficBytes / 1_000_000.0));
            avail2.append(r2 == null ? "null" : r2.availSec);
        }
        d1Mb.append(']');
        d2Mb.append(']');
        avail2.append(']');

        String fields = String.format(
            Locale.ROOT,
            "\"cell_id\":%s,\"site_id\":%s,\"cluster\":%s,\"vendor\":%s,\"band_mhz\":%d,\"status\":%s,"
                + "\"day1_traffic_mb\":%s,\"day2_traffic_mb\":%s,\"day2_avail_sec\":%s",
            Json.escape(meta.cellId()),
            Json.escape(meta.siteId()),
            Json.escape(meta.cluster()),
            Json.escape(meta.vendor()),
            meta.bandMhz(),
            Json.escape(meta.status()),
            d1Mb,
            d2Mb,
            avail2
        );
        sendApiJson(ex, 200, fields);
    }

    private void handleStatic(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if ("/".equals(path) || path.isEmpty()) {
            path = "/index.html";
        }
        Path target = webDir.resolve(path.substring(1)).normalize();
        if (!target.startsWith(webDir.normalize()) || !Files.isRegularFile(target)) {
            byte[] notFound = "Not Found".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(404, notFound.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(notFound);
            }
            return;
        }
        String contentType = "text/plain; charset=utf-8";
        if (path.endsWith(".html")) contentType = "text/html; charset=utf-8";
        else if (path.endsWith(".css")) contentType = "text/css; charset=utf-8";
        else if (path.endsWith(".js")) contentType = "application/javascript; charset=utf-8";

        byte[] bytes = Files.readAllBytes(target);
        ex.getResponseHeaders().set("Content-Type", contentType);
        ex.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void sendApiJson(HttpExchange ex, int status, String innerFieldsJson) throws IOException {
        byte[] bytes = Json.apiDocument(innerFieldsJson).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}

package noc;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * Streaming CSV audit utility. Reads kpi_5min.csv line-by-line without loading
 * the entire file into memory, verifying R1 duplicates and vendor PRB ranges.
 */
public final class Audit {

    static final class CellMeta {
        final String cellId;
        final String siteId;
        final String cluster;
        final String vendor;
        final int bandMhz;
        final String status;
        final Instant decommissionedAt;

        CellMeta(String cellId, String siteId, String cluster, String vendor,
                 int bandMhz, String status, Instant decommissionedAt) {
            this.cellId = cellId;
            this.siteId = siteId;
            this.cluster = cluster;
            this.vendor = vendor;
            this.bandMhz = bandMhz;
            this.status = status;
            this.decommissionedAt = decommissionedAt;
        }
    }

    static final class PrbStats {
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        double sum = 0.0;
        long count = 0;
        long empty = 0;
    }

    public static Map<String, CellMeta> loadCells(Path cellsPath) throws IOException {
        Map<String, CellMeta> map = new HashMap<>();
        try (BufferedReader br = Files.newBufferedReader(cellsPath, StandardCharsets.UTF_8)) {
            String header = br.readLine();
            if (header == null) return map;
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;
                String[] parts = line.split(",", -1);
                Instant decomm = parts[6].isBlank() ? null : Instant.parse(parts[6].trim());
                CellMeta meta = new CellMeta(
                    parts[0].trim(), parts[1].trim(), parts[2].trim(), parts[3].trim(),
                    Integer.parseInt(parts[4].trim()), parts[5].trim(), decomm
                );
                map.put(meta.cellId, meta);
            }
        }
        return map;
    }

    public static void main(String[] args) throws IOException {
        Path dataDir = Path.of("data");
        for (int i = 0; i < args.length - 1; i++) {
            if ("--data".equals(args[i])) {
                dataDir = Path.of(args[i + 1]);
            }
        }

        Map<String, CellMeta> cells = loadCells(dataDir.resolve("cells.csv"));
        System.out.println("Loaded cells: " + cells.size());

        Map<String, Long> maxSeqByKey = new HashMap<>(300_000);
        Map<String, PrbStats> prbByVendor = new TreeMap<>();

        long rawRows = 0;
        long duplicates = 0;
        long tiedSeq = 0;
        long unknownCells = 0;
        long afterDecomm = 0;
        Instant minTs = null;
        Instant maxTs = null;

        try (BufferedReader br = Files.newBufferedReader(dataDir.resolve("kpi_5min.csv"), StandardCharsets.UTF_8)) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;
                rawRows++;
                String[] p = line.split(",", -1);
                long seq = Long.parseLong(p[0]);
                String tsStr = p[1];
                String cellId = p[2];
                String prbStr = p[4];

                CellMeta meta = cells.get(cellId);
                String vendor = meta == null ? "UNKNOWN" : meta.vendor;
                if (meta == null) unknownCells++;

                Instant ts = Instant.parse(tsStr);
                if (minTs == null || ts.isBefore(minTs)) minTs = ts;
                if (maxTs == null || ts.isAfter(maxTs)) maxTs = ts;
                if (meta != null && meta.decommissionedAt != null && !ts.isBefore(meta.decommissionedAt)) {
                    afterDecomm++;
                }

                String key = cellId + "|" + tsStr;
                Long prevSeq = maxSeqByKey.putIfAbsent(key, seq);
                if (prevSeq != null) {
                    duplicates++;
                    if (seq == prevSeq) tiedSeq++;
                    else if (seq > prevSeq) maxSeqByKey.put(key, seq);
                }

                PrbStats st = prbByVendor.computeIfAbsent(vendor, k -> new PrbStats());
                if (prbStr.isBlank()) {
                    st.empty++;
                } else {
                    double v = Double.parseDouble(prbStr);
                    if (v < st.min) st.min = v;
                    if (v > st.max) st.max = v;
                    st.sum += v;
                    st.count++;
                }
            }
        }

        System.out.println("Raw rows streamed      : " + rawRows);
        System.out.println("Unique (cell, ts) [A1] : " + maxSeqByKey.size());
        System.out.println("Duplicates dropped     : " + duplicates + " (tied seq: " + tiedSeq + ")");
        System.out.println("Unknown cell rows      : " + unknownCells);
        System.out.println("Timestamp range (UTC)  : " + minTs + " .. " + maxTs);
        System.out.println("Rows >= decomm_at      : " + afterDecomm);
        System.out.println("PRB stats by vendor:");
        for (var entry : prbByVendor.entrySet()) {
            PrbStats st = entry.getValue();
            System.out.printf("  %-8s count=%d empty=%d min=%.4f max=%.4f raw_mean=%.4f%n",
                entry.getKey(), st.count, st.empty, st.min, st.max, st.sum / st.count);
        }
    }
}

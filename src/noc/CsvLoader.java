package noc;

import noc.Models.CellMeta;
import noc.Models.MaintenanceWindow;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Loads static reference tables (cells.csv and maintenance.csv). */
public final class CsvLoader {

    private static final DateTimeFormatter IST_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    private static final ZoneOffset IST_OFFSET = ZoneOffset.ofHoursMinutes(5, 30);

    private CsvLoader() {}

    public static Map<String, CellMeta> loadCells(Path path) throws IOException {
        Map<String, CellMeta> cells = new HashMap<>(600);
        try (BufferedReader br = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;
                String[] p = line.split(",", -1);
                Instant decomm = p[6].isBlank() ? null : Instant.parse(p[6].trim());
                CellMeta meta = new CellMeta(
                    p[0].trim(),
                    p[1].trim(),
                    p[2].trim(),
                    p[3].trim(),
                    Integer.parseInt(p[4].trim()),
                    p[5].trim(),
                    decomm
                );
                cells.put(meta.cellId(), meta);
            }
        }
        return cells;
    }

    public static Map<String, List<MaintenanceWindow>> loadMaintenance(Path path) throws IOException {
        Map<String, List<MaintenanceWindow>> bySite = new HashMap<>();
        try (BufferedReader br = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;
                String[] p = line.split(",", -1);
                Instant startUtc = LocalDateTime.parse(p[3].trim(), IST_FMT).toInstant(IST_OFFSET);
                Instant endUtc = LocalDateTime.parse(p[4].trim(), IST_FMT).toInstant(IST_OFFSET);
                MaintenanceWindow win = new MaintenanceWindow(
                    p[0].trim(),
                    p[1].trim(),
                    p[2].trim(),
                    startUtc,
                    endUtc
                );
                bySite.computeIfAbsent(win.siteId(), k -> new ArrayList<>()).add(win);
            }
        }
        return bySite;
    }
}

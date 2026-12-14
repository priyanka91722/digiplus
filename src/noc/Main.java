package noc;

import noc.Models.PipelineSummary;
import noc.Models.SleepingCellSuspect;
import noc.Pipeline.PipelineResult;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * CLI entrypoint for running the streaming NOC pipeline, incremental late-feed
 * updates, worker benchmarks, and Operations Console HTTP server.
 */
public final class Main {

    private Main() {}

    public static void main(String[] args) throws Exception {
        Path dataDir = Path.of("data");
        Path webDir = Path.of("web");
        Path latePath = null;
        int workers = 4;
        int port = 8080;
        int minDown = Config.INCIDENT_MIN_CONSECUTIVE;
        boolean serve = false;
        boolean benchmark = false;
        boolean skipLate = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data" -> { if (i + 1 < args.length) dataDir = Path.of(args[++i]); }
                case "--web" -> { if (i + 1 < args.length) webDir = Path.of(args[++i]); }
                case "--late" -> { if (i + 1 < args.length) latePath = Path.of(args[++i]); }
                case "--no-late" -> skipLate = true;
                case "--workers" -> { if (i + 1 < args.length) workers = Integer.parseInt(args[++i]); }
                case "--port" -> { if (i + 1 < args.length) port = Integer.parseInt(args[++i]); }
                case "--min-down" -> { if (i + 1 < args.length) minDown = Integer.parseInt(args[++i]); }
                case "--serve" -> serve = true;
                case "--benchmark" -> benchmark = true;
                default -> { /* ignore unknown flags */ }
            }
        }

        if (benchmark) {
            runBenchmark(dataDir, minDown);
            return;
        }

        if (latePath == null && !skipLate) {
            Path candidate = dataDir.resolve("kpi_late.csv");
            if (Files.isRegularFile(candidate)) {
                latePath = candidate;
            }
        }

        PipelineResult res = Pipeline.run(dataDir, workers, minDown);
        boolean lateApplied = false;
        if (latePath != null && Files.isRegularFile(latePath)) {
            res = Pipeline.applyLateFeed(res, latePath, minDown);
            lateApplied = true;
        }

        List<SleepingCellSuspect> suspects = SleepingCellDetector.detect(res, false);
        printSummary(res.summary, suspects, minDown, lateApplied);

        if (serve) {
            new Server(res, suspects, webDir, lateApplied, minDown).start(port);
        }
    }

    private static void runBenchmark(Path dataDir, int minDown) throws Exception {
        // Warmup JVM JIT once, then measure 1 worker vs 4 workers cleanly
        Pipeline.run(dataDir, 1, minDown);
        PipelineResult r1 = Pipeline.run(dataDir, 1, minDown);
        PipelineResult r4 = Pipeline.run(dataDir, 4, minDown);

        System.out.println("=== Streaming Pipeline Benchmark ===");
        System.out.printf("1 worker : %d ms | %.0f rows/sec | clean=%d%n",
            r1.summary.elapsedMillis(), r1.summary.rowsPerSecond(), r1.summary.cleanReadings());
        System.out.printf("4 workers: %d ms | %.0f rows/sec | clean=%d%n",
            r4.summary.elapsedMillis(), r4.summary.rowsPerSecond(), r4.summary.cleanReadings());
    }

    private static void printSummary(
        PipelineSummary s,
        List<SleepingCellSuspect> suspects,
        int minDown,
        boolean lateApplied
    ) {
        System.out.printf("Handover Ref        : %s%n", Config.HANDOVER_REF);
        System.out.printf("Workers             : %d (%d ms, %.0f rows/sec)%n",
            s.workers(), s.elapsedMillis(), s.rowsPerSecond());
        System.out.printf("Change Request      : min_down=%d, late_feed_applied=%s%n", minDown, lateApplied);
        System.out.printf("Clean readings      : %d (dropped %d duplicates)%n",
            s.cleanReadings(), s.duplicatesDropped());
        System.out.printf("Total traffic       : %.2f GB%n", s.totalTrafficGb());
        System.out.printf("Unplanned incidents : %d (total=%d, planned=%d)%n",
            s.unplannedIncidents(), s.totalIncidents(), s.plannedIncidents());
        System.out.printf("Mean PRB            : %.2f%%%n", s.meanPrbPct());
        System.out.printf("Sleeping cells      : %s%n",
            String.join(",", suspects.stream().map(SleepingCellSuspect::cellId).toList()));
    }
}

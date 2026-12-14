package noc;

import noc.Models.PipelineSummary;
import noc.Models.SleepingCellSuspect;
import noc.Pipeline.PipelineResult;

import java.nio.file.Path;
import java.util.List;

/**
 * CLI entrypoint for running the streaming NOC pipeline, worker benchmarks,
 * and Operations Console HTTP server.
 */
public final class Main {

    private Main() {}

    public static void main(String[] args) throws Exception {
        Path dataDir = Path.of("data");
        Path webDir = Path.of("web");
        int workers = 4;
        int port = 8080;
        boolean serve = false;
        boolean benchmark = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data" -> { if (i + 1 < args.length) dataDir = Path.of(args[++i]); }
                case "--web" -> { if (i + 1 < args.length) webDir = Path.of(args[++i]); }
                case "--workers" -> { if (i + 1 < args.length) workers = Integer.parseInt(args[++i]); }
                case "--port" -> { if (i + 1 < args.length) port = Integer.parseInt(args[++i]); }
                case "--serve" -> serve = true;
                case "--benchmark" -> benchmark = true;
                default -> { /* ignore unknown flags */ }
            }
        }

        if (benchmark) {
            runBenchmark(dataDir);
            return;
        }

        PipelineResult res = Pipeline.run(dataDir, workers);
        List<SleepingCellSuspect> suspects = SleepingCellDetector.detect(res, false);
        printSummary(res.summary, suspects);

        if (serve) {
            new Server(res, suspects, webDir).start(port);
        }
    }

    private static void runBenchmark(Path dataDir) throws Exception {
        // Warmup JVM JIT once, then measure 1 worker vs 4 workers cleanly
        Pipeline.run(dataDir, 1);
        PipelineResult r1 = Pipeline.run(dataDir, 1);
        PipelineResult r4 = Pipeline.run(dataDir, 4);

        System.out.println("=== Streaming Pipeline Benchmark ===");
        System.out.printf("1 worker : %d ms | %.0f rows/sec | clean=%d%n",
            r1.summary.elapsedMillis(), r1.summary.rowsPerSecond(), r1.summary.cleanReadings());
        System.out.printf("4 workers: %d ms | %.0f rows/sec | clean=%d%n",
            r4.summary.elapsedMillis(), r4.summary.rowsPerSecond(), r4.summary.cleanReadings());
    }

    private static void printSummary(PipelineSummary s, List<SleepingCellSuspect> suspects) {
        System.out.printf("Handover Ref        : %s%n", Config.HANDOVER_REF);
        System.out.printf("Workers             : %d (%d ms, %.0f rows/sec)%n",
            s.workers(), s.elapsedMillis(), s.rowsPerSecond());
        System.out.printf("A1 Clean readings   : %d (dropped %d duplicates)%n",
            s.cleanReadings(), s.duplicatesDropped());
        System.out.printf("A2 Total traffic    : %.2f GB%n", s.totalTrafficGb());
        System.out.printf("A3 Unplanned inc.   : %d (total=%d, planned=%d)%n",
            s.unplannedIncidents(), s.totalIncidents(), s.plannedIncidents());
        System.out.printf("A4 Mean PRB         : %.2f%%%n", s.meanPrbPct());
        System.out.printf("A5 Sleeping cells   : %s%n",
            String.join(",", suspects.stream().map(SleepingCellSuspect::cellId).toList()));
    }
}

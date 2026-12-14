package noc;

import noc.Models.Incident;
import noc.Models.PipelineSummary;
import noc.Pipeline.PipelineResult;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Automated verification suite for R1-R7 rules, incremental late-feed merge,
 * the 3-interval incident rule, and the NOC-5845 JSON contract.
 */
public final class Tests {

    public static void main(String[] args) throws Exception {
        testSyntheticRulesAndIncrementalChange();
        testJsonContract();
        System.out.println("ALL UNIT TESTS PASSED");
    }

    private static void testSyntheticRulesAndIncrementalChange() throws IOException, InterruptedException {
        Path tmp = Files.createTempDirectory("noc-test");
        try {
            Files.writeString(tmp.resolve("cells.csv"),
                "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
                    + "S1-1,S1,CL-01,CHARLIE,700,active,\n"
                    + "S1-2,S1,CL-01,CHARLIE,1800,active,\n"
                    + "S2-1,S2,CL-01,BRAVO,700,active,\n"
            );
            // Window for S1: 2026-12-07 05:30 to 06:00 IST = 2026-12-07T00:00Z to 00:30Z
            Files.writeString(tmp.resolve("maintenance.csv"),
                "ticket,site_id,activity,start_ist,end_ist\n"
                    + "CHG-1,S1,Test,2026-12-07 05:30,2026-12-07 06:00\n"
            );

            Files.writeString(tmp.resolve("kpi_5min.csv"),
                "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
                    + "5,2026-12-07T00:00:00Z,S1-1,9999,0.90,0,0,0,300\n"
                    + "10,2026-12-07T00:00:00Z,S1-1,1000,0.50,0,0,0,0\n"
                    + "11,2026-12-07T00:05:00Z,S1-1,500,,0,0,0,0\n"
                    + "12,2026-12-07T00:10:00Z,S1-1,1500,0.50,5,0,5,300\n"
                    + "13,2026-12-07T00:05:00Z,S1-2,2000,0.50,0,0,0,0\n"
                    + "14,2026-12-07T00:10:00Z,S1-2,2000,0.50,0,0,0,0\n"
                    + "15,2026-12-07T00:00:00Z,S2-1,1000000000,20.0,0,0,0,0\n"
                    + "16,2026-12-07T00:05:00Z,S2-1,1000000000,20.0,5,0,5,300\n"
                    + "17,2026-12-07T00:15:00Z,S2-1,2000000000,20.0,0,0,0,0\n"
                    + "18,2026-12-07T00:20:00Z,S2-1,2000000000,20.0,0,0,0,0\n"
            );

            // Baseline with minDown = 2
            PipelineResult res = Pipeline.run(tmp, 2, 2);
            PipelineSummary s = res.summary;
            assertEq(9L, s.cleanReadings(), "clean readings after R1");
            assertEq(1L, s.duplicatesDropped(), "duplicates dropped");

            double expectedGb = 1_000_001_500.0 / 1_000_000_000.0;
            if (Math.abs(s.totalTrafficGb() - expectedGb) > 1e-9) {
                throw new AssertionError("Expected GB " + expectedGb + " got " + s.totalTrafficGb());
            }
            if (Math.abs(s.meanPrbPct() - 35.0) > 1e-9) {
                throw new AssertionError("Expected PRB 35.0 got " + s.meanPrbPct());
            }

            List<Incident> incs = res.incidents;
            assertEq(2, incs.size(), "baseline incident count");
            assertEq(1, s.plannedIncidents(), "baseline planned");
            assertEq(1, s.unplannedIncidents(), "baseline unplanned");

            // Change request: incremental late feed fills S2-1 at 00:25Z (3rd down in a row)
            // and bumps minDown from 2 to 3 (so S1's 2-interval outages drop out).
            Files.writeString(tmp.resolve("kpi_late.csv"),
                "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
                    + "100,2026-12-07T00:25:00Z,S2-1,2500000000,20.0,0,0,0,0\n"
            );
            PipelineResult updated = Pipeline.applyLateFeed(res, tmp.resolve("kpi_late.csv"), 3);
            assertEq(10L, updated.summary.cleanReadings(), "post-late clean readings");
            double expectedUpdatedGb = 1_500_001_500.0 / 1_000_000_000.0;
            if (Math.abs(updated.summary.totalTrafficGb() - expectedUpdatedGb) > 1e-9) {
                throw new AssertionError("Expected updated GB " + expectedUpdatedGb + " got " + updated.summary.totalTrafficGb());
            }
            assertEq(1, updated.summary.totalIncidents(), "post-change incident count (min_down=3)");
            assertEq(1, updated.summary.unplannedIncidents(), "post-change unplanned");
        } finally {
            Files.deleteIfExists(tmp.resolve("kpi_late.csv"));
            Files.deleteIfExists(tmp.resolve("kpi_5min.csv"));
            Files.deleteIfExists(tmp.resolve("cells.csv"));
            Files.deleteIfExists(tmp.resolve("maintenance.csv"));
            Files.deleteIfExists(tmp);
        }
    }

    private static void testJsonContract() {
        String doc = Json.apiDocument("\"ok\":true");
        if (!doc.startsWith("{\"handover_ref\":\"NOC-5845\",")) {
            throw new AssertionError("Missing handover_ref in JSON: " + doc);
        }
    }

    private static void assertEq(long expected, long actual, String label) {
        if (expected != actual) {
            throw new AssertionError(label + ": expected " + expected + " but got " + actual);
        }
    }
}

package com.ace;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.sql.*;
import java.util.*;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

/**
 * EOD Schema Data Loader
 *
 * Parses eod_public-x.x.zip and loads schema + selection rule data into Oracle.
 *
 * Usage:
 *   java -cp "EodLoader.jar:ojdbc8.jar" EodLoader \
 *        <zip_path> <jdbc_url> <username> <password>
 *
 * Example:
 *   java -cp "EodLoader.jar:ojdbc8.jar" EodLoader \
 *        C:/staging/eod_public-3.3.zip \
 *        jdbc:oracle:thin:@localhost:1521:ORCL \
 *        staging password123
 */
public class EodLoader {

    // -----------------------------------------------------------------------
    // SQL
    // -----------------------------------------------------------------------
    private static final String TRUNCATE_RULES  = "TRUNCATE TABLE staging.eod_selection_rule";
    private static final String TRUNCATE_SCHEMA = "TRUNCATE TABLE staging.eod_schema";

    private static final String INSERT_SCHEMA =
            "INSERT INTO staging.eod_schema " +
                    "(schema_id, schema_name, naaccr_schema_id, ajcc_version, eod_version, last_modified) " +
                    "VALUES (?, ?, ?, ?, ?, ?)";

    private static final String INSERT_RULE =
            "INSERT INTO staging.eod_selection_rule " +
                    "(schema_id, row_seq, site_low, site_high, hist_low, hist_high, " +
                    " year_low, year_high, behavior, discriminator_1, discriminator_2) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String INSERT_LOG =
            "INSERT INTO staging.eod_load_log " +
                    "(eod_version, zip_file_path, schemas_loaded, rules_loaded, status, error_message) " +
                    "VALUES (?, ?, ?, ?, ?, ?)";

    // -----------------------------------------------------------------------
    // Entry point
    // -----------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
      /*  if (args.length < 4) {
            System.err.println("Usage: EodLoader <zip_path> <jdbc_url> <username> <password>");
            System.exit(1);
        }*/

        String zipPath  = "C:\\Users\\ggraves\\Downloads\\eod\\eod_public-3.3.zip"; //args[0];
        String jdbcUrl  = "jdbc:oracle:thin:@192.168.144.144:1521/freepdb1"; //args[1];
        String username = "develope"; //args[2];
        String password = "merlin"; //args[3];

        System.out.println("EOD Loader starting...");
        System.out.println("  Zip:  " + zipPath);
        System.out.println("  JDBC: " + jdbcUrl);
        System.out.println("  User: " + username);

        Connection conn = null;
        int schemasLoaded = 0;
        int rulesLoaded   = 0;
        String eodVersion = "unknown";

        // selectionTableId -> list of schemaIds that reference it
        // Built during Pass 1 by reading schema_selection_table field
        Map<String, List<String>> selectionTableToSchemas = new HashMap<>();

        try {
            conn = DriverManager.getConnection(jdbcUrl, username, password);
            conn.setAutoCommit(false);

            // ----------------------------------------------------------------
            // 1. Truncate existing data (rules first due to FK)
            // ----------------------------------------------------------------
            System.out.println("\nTruncating existing data...");
            try (Statement st = conn.createStatement()) {
                st.execute(TRUNCATE_RULES);
                st.execute(TRUNCATE_SCHEMA);
            }
            System.out.println("  Tables truncated.");

            ObjectMapper mapper = new ObjectMapper();

            try (ZipFile zipFile = new ZipFile(zipPath);
                 PreparedStatement psSchema = conn.prepareStatement(INSERT_SCHEMA);
                 PreparedStatement psRule   = conn.prepareStatement(INSERT_RULE)) {

                // ------------------------------------------------------------
                // Pass 1: Load schemas, build selectionTable -> schemaId map
                // ------------------------------------------------------------
                System.out.println("\nLoading schemas...");
                Enumeration<? extends ZipEntry> entries = zipFile.entries();

                while (entries.hasMoreElements()) {
                    ZipEntry entry = entries.nextElement();
                    if (!entry.getName().startsWith("schemas/") ||
                            !entry.getName().endsWith(".json")      ||
                            entry.isDirectory()) {
                        continue;
                    }

                    try (InputStream is = zipFile.getInputStream(entry)) {
                        JsonNode root = mapper.readTree(is);

                        String schemaId        = root.path("id").asText(null);
                        String schemaName      = root.path("name").asText("");
                        String selectionTable  = root.path("schema_selection_table").asText(null);
                        eodVersion             = root.path("version").asText(eodVersion);
                        String lastMod         = root.path("last_modified").asText(null);

                        if (schemaId == null || schemaId.isEmpty()) {
                            System.out.println("  WARN: skipping schema with no id in "
                                    + entry.getName());
                            continue;
                        }

                        // Build reverse mapping: selectionTable -> [schemaId, ...]
                        if (selectionTable != null && !selectionTable.isEmpty()) {
                            selectionTableToSchemas
                                    .computeIfAbsent(selectionTable, k -> new ArrayList<>())
                                    .add(schemaId);
                        }

                        // Extract naaccr_schema_id from outputs
                        String naaccrId = null;
                        JsonNode outputs = root.path("outputs");
                        if (outputs.isArray()) {
                            for (JsonNode o : outputs) {
                                if ("naaccr_schema_id".equals(o.path("key").asText())) {
                                    naaccrId = o.path("default").asText(null);
                                    break;
                                }
                            }
                        }

                        String ajccVersion = deriveAjccVersion(naaccrId);

                        psSchema.setString(1, schemaId);
                        psSchema.setString(2, schemaName);
                        psSchema.setString(3, naaccrId);
                        psSchema.setString(4, ajccVersion);
                        psSchema.setString(5, eodVersion);
                        psSchema.setString(6, lastMod);
                        psSchema.addBatch();
                        schemasLoaded++;

                        if (schemasLoaded % 50 == 0) {
                            psSchema.executeBatch();
                            System.out.println("  " + schemasLoaded + " schemas loaded...");
                        }
                    }
                }
                psSchema.executeBatch();
                System.out.println("  Total schemas loaded: " + schemasLoaded);
                System.out.println("  Selection table mappings: "
                        + selectionTableToSchemas.size());

                // ------------------------------------------------------------
                // Pass 2: Load selection rules using the reverse map
                //         Each row in a selection table is inserted once per
                //         schema that references that selection table
                // ------------------------------------------------------------
                System.out.println("\nLoading selection rules...");
                entries = zipFile.entries();

                while (entries.hasMoreElements()) {
                    ZipEntry entry = entries.nextElement();
                    if (!entry.getName().startsWith("tables/schema_selection_") ||
                            !entry.getName().endsWith(".json") ||
                            entry.isDirectory()) {
                        continue;
                    }

                    try (InputStream is = zipFile.getInputStream(entry)) {
                        JsonNode root = mapper.readTree(is);

                        String tableId = root.path("id").asText("");

                        // Look up which schemas reference this selection table
                        List<String> schemaIds = selectionTableToSchemas.get(tableId);
                        if (schemaIds == null || schemaIds.isEmpty()) {
                            System.out.println("  SKIP: selection table '" + tableId
                                    + "' not referenced by any schema");
                            continue;
                        }

                        // Parse definition column order
                        List<String> colOrder = new ArrayList<>();
                        JsonNode definition = root.path("definition");
                        if (definition.isArray()) {
                            for (JsonNode col : definition) {
                                String key = col.path("key").asText();
                                if (!"result".equals(key)) {
                                    colOrder.add(key);
                                }
                            }
                        }

                        JsonNode rows = root.path("rows");
                        if (!rows.isArray()) continue;

                        // Insert rules for EACH schema that uses this table
                        for (String schemaId : schemaIds) {
                            int rowSeq = 0;
                            for (JsonNode row : rows) {
                                if (!row.isArray()) continue;

                                Map<String, String> colValues = new LinkedHashMap<>();
                                for (int i = 0; i < colOrder.size() && i < row.size(); i++) {
                                    colValues.put(colOrder.get(i), row.get(i).asText(""));
                                }

                                String siteVal  = colValues.getOrDefault("site",            "*");
                                String histVal  = colValues.getOrDefault("hist",            "*");
                                String yearVal  = colValues.getOrDefault("year_dx",         "*");
                                String behavVal = colValues.getOrDefault("behavior",        "*");
                                String disc1Val = colValues.getOrDefault("discriminator_1", "*");
                                String disc2Val = colValues.getOrDefault("discriminator_2", "*");

                                List<String[]> siteRanges = parseRanges(siteVal, true);
                                List<String[]> histRanges = parseRanges(histVal, false);
                                int[]          yearRange  = parseYearRange(yearVal);

                                for (String[] siteR : siteRanges) {
                                    for (String[] histR : histRanges) {
                                        psRule.setString(1, schemaId);
                                        psRule.setInt   (2, rowSeq);
                                        psRule.setString(3, siteR[0]);
                                        psRule.setString(4, siteR[1]);
                                        psRule.setString(5, histR[0]);
                                        psRule.setString(6, histR[1]);

                                        if (yearRange == null) {
                                            psRule.setNull(7, Types.INTEGER);
                                            psRule.setNull(8, Types.INTEGER);
                                        } else {
                                            psRule.setInt(7, yearRange[0]);
                                            psRule.setInt(8, yearRange[1]);
                                        }

                                        setNullableString(psRule, 9,  behavVal);
                                        setNullableString(psRule, 10, disc1Val);
                                        setNullableString(psRule, 11, disc2Val);

                                        psRule.addBatch();
                                        rulesLoaded++;

                                        if (rulesLoaded % 500 == 0) {
                                            psRule.executeBatch();
                                            System.out.println("  " + rulesLoaded
                                                    + " rules loaded...");
                                        }
                                    }
                                }
                                rowSeq++;
                            }
                        }
                    }
                }
                psRule.executeBatch();
                System.out.println("  Total rules loaded: " + rulesLoaded);
            }

            // ----------------------------------------------------------------
            // Log success and commit
            // ----------------------------------------------------------------
            logRun(conn, eodVersion, zipPath, schemasLoaded, rulesLoaded, "SUCCESS", null);
            conn.commit();
            System.out.println("\nLoad complete. Committed successfully.");

        } catch (Exception e) {
            System.err.println("\nLoad FAILED: " + e.getMessage());
            e.printStackTrace();
            if (conn != null) {
                try {
                    logRun(conn, eodVersion, zipPath, schemasLoaded, rulesLoaded,
                            "FAILED", e.getMessage());
                    conn.commit();
                    conn.rollback();
                } catch (SQLException ignore) {}
            }
            System.exit(1);
        } finally {
            if (conn != null) {
                try { conn.close(); } catch (SQLException ignore) {}
            }
        }
    }

    // -----------------------------------------------------------------------
    // Parse a range cell like "C210-C212,C218" or "8000-8700, 8720-8790"
    // isSite=true handles C-code ranges e.g. C210-C212
    // Returns list of [low, high] pairs (null/null for wildcard)
    // -----------------------------------------------------------------------
    private static List<String[]> parseRanges(String val, boolean isSite) {
        List<String[]> result = new ArrayList<>();
        if (val == null || val.trim().isEmpty() || "*".equals(val.trim())) {
            result.add(new String[]{null, null});
            return result;
        }
        String[] parts = val.split(",");
        for (String part : parts) {
            part = part.trim();
            if (part.isEmpty()) continue;

            if (isSite) {
                // Site ranges: C210-C212 (dash between two C-prefixed codes)
                if (part.matches("C\\d+-C\\d+")) {
                    int dashIdx = part.indexOf('-', 1);
                    String low  = part.substring(0, dashIdx).trim();
                    String high = part.substring(dashIdx + 1).trim();
                    result.add(new String[]{low, high});
                } else {
                    result.add(new String[]{part, part});
                }
            } else {
                // Numeric ranges: 8000-8700
                if (part.contains("-")) {
                    int dashIdx = part.indexOf('-');
                    String low  = part.substring(0, dashIdx).trim();
                    String high = part.substring(dashIdx + 1).trim();
                    result.add(new String[]{low, high});
                } else {
                    result.add(new String[]{part, part});
                }
            }
        }
        if (result.isEmpty()) {
            result.add(new String[]{null, null});
        }
        return result;
    }

    // -----------------------------------------------------------------------
    // Parse year range like "2018-2022", "2023-9998,9999,", "*"
    // Returns [low, high] or null for wildcard
    // -----------------------------------------------------------------------
    private static int[] parseYearRange(String val) {
        if (val == null || val.trim().isEmpty() || "*".equals(val.trim())) {
            return null;
        }
        String[] parts = val.split(",");
        for (String part : parts) {
            part = part.trim();
            if (part.isEmpty()) continue;
            if (part.contains("-")) {
                try {
                    int dashIdx = part.indexOf('-');
                    int low  = Integer.parseInt(part.substring(0, dashIdx).trim());
                    int high = Integer.parseInt(part.substring(dashIdx + 1).trim());
                    if (high >= 9998) high = 9999;
                    return new int[]{low, high};
                } catch (NumberFormatException e) {
                    // skip malformed
                }
            } else {
                try {
                    int year = Integer.parseInt(part.trim());
                    if (year >= 9998) return null;
                    return new int[]{year, year};
                } catch (NumberFormatException e) {
                    // skip
                }
            }
        }
        return null;
    }

    // -----------------------------------------------------------------------
    // Set param as NULL if value is wildcard or blank
    // -----------------------------------------------------------------------
    private static void setNullableString(PreparedStatement ps, int idx, String val)
            throws SQLException {
        if (val == null || val.trim().isEmpty() || "*".equals(val.trim())) {
            ps.setNull(idx, Types.VARCHAR);
        } else {
            ps.setString(idx, val.trim());
        }
    }

    // -----------------------------------------------------------------------
    // Derive AJCC version: naaccr IDs starting with "09" are v9, else v8
    // -----------------------------------------------------------------------
    private static String deriveAjccVersion(String naaccrId) {
        if (naaccrId == null || naaccrId.isEmpty()) return null;
        return naaccrId.startsWith("09") ? "9" : "8";
    }

    // -----------------------------------------------------------------------
    // Log the ETL run result
    // -----------------------------------------------------------------------
    private static void logRun(Connection conn, String version, String zipPath,
                               int schemas, int rules, String status, String error)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_LOG)) {
            ps.setString(1, version);
            ps.setString(2, zipPath);
            ps.setInt   (3, schemas);
            ps.setInt   (4, rules);
            ps.setString(5, status);
            ps.setString(6, error != null && error.length() > 4000
                    ? error.substring(0, 4000) : error);
            ps.executeUpdate();
        }
    }
}

package org.pih.petl.job;

import org.pih.petl.PetlException;
import org.springframework.stereotype.Component;

/**
 * Runs the extract of an import, as SqlServerImportJob does, but instead of loading the result set it logs one line
 * that digests it: rows, checksums and times.  The line lets two runs of the same extract (eg. against different
 * database engines) be compared without moving or logging any data.
 *
 * Fields are separated by tabs, with an empty field where nothing applies:
 * PETL-EXTRACT-DIGEST, label, status (ok, skipped or error), rows, checksum, columns_checksum, ms_to_first_row,
 * ms_total, error, ms_extract
 *
 * ms_to_first_row and ms_total time the extract's query (its last statement) only.  ms_extract times the whole extract:
 * the context statements before the query, which often do most of the work (temporary tables), and the query.  It
 * comes last so that readers of the earlier fields are unaffected.
 *
 * A failing extract, connection check or conditional is logged as an error line and does not fail the job, so a
 * comparison run carries on.  A configuration error (no label, no datasource, no query) still throws.
 */
@Component("sql-extract-digest")
public class SqlExtractDigestJob extends SqlExtractJob {

    private static final String MARKER = "PETL-EXTRACT-DIGEST";

    @Override
    protected void run(ExtractContext ctx, String query) throws Exception {
        String label = getLabel(ctx);
        long extractStartNanos = System.nanoTime();
        extract(ctx, query, null, (rs, queryStartNanos) -> {
            ResultSetDigest digest = ResultSetDigest.of(rs, queryStartNanos);
            long millisExtract = (System.nanoTime() - extractStartNanos) / 1_000_000;
            logLine(label, "ok", Long.toString(digest.getRows()), digest.getChecksum(),
                    digest.getColumnsChecksum(), Long.toString(digest.getMillisToFirstRow()),
                    Long.toString(digest.getMillisTotal()), "", Long.toString(millisExtract));
        });
    }

    @Override
    protected void onSkipped(ExtractContext ctx) {
        logLine(getLabel(ctx), "skipped", "", "", "", "", "", "", "");
    }

    /**
     * Any failure once the configuration has been read (the extract, but also the connection check and the
     * conditional) is logged as an error line, so a comparison run carries on.  A configuration error, where the
     * label, the datasource or the query is missing, is rethrown: there is no label to log it under, or it is a
     * mistake in the job's file that no comparison should hide.
     */
    @Override
    protected void onFailure(ExtractContext ctx, Exception e) throws Exception {
        if (!isConfigured(ctx)) {
            throw e;
        }
        logLine(getLabel(ctx), "error", "", "", "", "", "", sanitise(e), "");
    }

    /**
     * @return true if the label, the datasource and the query are all configured
     */
    private boolean isConfigured(ExtractContext ctx) {
        try {
            String label = ctx.getConfigReader().getString("label");
            return label != null && !label.trim().isEmpty()
                    && ctx.getSourceDatasource() != null
                    && ctx.getConfigReader().getRequiredFileContents("extract", "query") != null;
        }
        catch (Exception configurationError) {
            return false;
        }
    }

    private String getLabel(ExtractContext ctx) {
        String label = ctx.getConfigReader().getString("label");
        if (label == null || label.trim().isEmpty()) {
            throw new PetlException("A label is required");
        }
        return label;
    }

    private void logLine(String... fields) {
        log.info(MARKER + "\t" + String.join("\t", fields));
    }

    /**
     * Messages from the database can quote data values, which are never logged.  So this keeps only the first line
     * of the message, up to its first single or double quote, with a ? to show that it was cut.
     */
    static String sanitise(Exception e) {
        String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        int newline = message.indexOf('\n');
        if (newline >= 0) {
            message = message.substring(0, newline);
        }
        int quote = firstQuote(message);
        if (quote >= 0) {
            message = message.substring(0, quote);
        }
        return message.replace("\r", "").replace("\t", " ") + "?";
    }

    private static int firstQuote(String message) {
        int single = message.indexOf('\'');
        int dbl = message.indexOf('"');
        if (single < 0 || (dbl >= 0 && dbl < single)) {
            return dbl;
        }
        return single;
    }
}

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
 * ms_total, error
 *
 * A failing extract is logged as an error line and does not fail the job, so a comparison run carries on.
 * A configuration error (no label, no query) still throws.
 */
@Component("sql-extract-digest")
public class SqlExtractDigestJob extends SqlExtractJob {

    private static final String MARKER = "PETL-EXTRACT-DIGEST";

    @Override
    protected void run(ExtractContext ctx, String query) throws Exception {
        String label = getLabel(ctx);
        try {
            extract(ctx, query, null, (rs, queryStartNanos) -> {
                ResultSetDigest digest = ResultSetDigest.of(rs, queryStartNanos);
                logLine(label, "ok", Long.toString(digest.getRows()), digest.getChecksum(),
                        digest.getColumnsChecksum(), Long.toString(digest.getMillisToFirstRow()),
                        Long.toString(digest.getMillisTotal()), "");
            });
        }
        catch (Exception e) {
            logLine(label, "error", "", "", "", "", "", sanitise(e));
        }
    }

    @Override
    protected void onSkipped(ExtractContext ctx) {
        logLine(getLabel(ctx), "skipped", "", "", "", "", "", "");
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
     * of the message, up to its first single quote, with a ? to show that it was cut.
     */
    static String sanitise(Exception e) {
        String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        int newline = message.indexOf('\n');
        if (newline >= 0) {
            message = message.substring(0, newline);
        }
        int quote = message.indexOf('\'');
        if (quote >= 0) {
            message = message.substring(0, quote);
        }
        return message.replace("\r", "").replace("\t", " ") + "?";
    }
}

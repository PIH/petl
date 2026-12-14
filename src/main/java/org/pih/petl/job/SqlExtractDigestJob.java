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
 * Each statement of the extract (context statements and query) also gets a line, to find which statement makes a
 * job slower on one engine than another:
 * PETL-STATEMENT-DIGEST, label, number (from 1), ms, statement
 * The statement is the start of its SQL, with whitespace collapsed and every quoted string replaced by ?, so no
 * value from the SQL is logged.  It is logged after the statement runs; a failing statement gets no line.
 *
 * A failing extract, connection check or conditional is logged as an error line and does not fail the job, so a
 * comparison run carries on.  A configuration error (no label, no datasource, no query) still throws.
 */
@Component("sql-extract-digest")
public class SqlExtractDigestJob extends SqlExtractJob {

    private static final String MARKER = "PETL-EXTRACT-DIGEST";
    private static final String STATEMENT_MARKER = "PETL-STATEMENT-DIGEST";
    static final int STATEMENT_LENGTH = 120;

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
    protected void onStatementTimed(ExtractContext ctx, int number, String sqlStatement, long millis) {
        log.info(STATEMENT_MARKER + "\t" + getLabel(ctx) + "\t" + number + "\t" + millis + "\t" + summarise(sqlStatement));
    }

    /**
     * The start of a statement, to recognise it by: comments removed, each quoted string (single or double quotes,
     * an unclosed one to the end) replaced by ?, whitespace (tabs and line breaks included) collapsed to single
     * spaces, then cut to STATEMENT_LENGTH characters.  One pass over the text, so that a quote mark inside a
     * comment cannot shift the pairing of the quotes after it and let a quoted string through.
     */
    static String summarise(String sqlStatement) {
        StringBuilder out = new StringBuilder();
        String sql = sqlStatement;
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            if (c == '\'' || c == '"') {
                i = endOfQuoted(sql, i);
                out.append('?');
            }
            else if (c == '#' || (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-'
                    && (i + 2 == n || Character.isWhitespace(sql.charAt(i + 2))))) {
                int eol = sql.indexOf('\n', i);
                i = eol < 0 ? n : eol;
                out.append(' ');
            }
            else if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int end = sql.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 2;
                out.append(' ');
            }
            else {
                out.append(c);
                i++;
            }
        }
        String s = out.toString().replaceAll("\\s+", " ").trim();
        return s.length() > STATEMENT_LENGTH ? s.substring(0, STATEMENT_LENGTH) : s;
    }

    /** The index just after the quoted string that starts at start: a backslash escapes, a doubled quote is one. */
    private static int endOfQuoted(String sql, int start) {
        char quote = sql.charAt(start);
        int i = start + 1;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\\') {
                i += 2;
            }
            else if (c == quote) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                    i += 2;
                }
                else {
                    return i + 1;
                }
            }
            else {
                i++;
            }
        }
        return sql.length();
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

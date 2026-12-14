package org.pih.petl.job;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;

/**
 * Summary of a result set read through JDBC: row count, an order-free checksum of the data, a checksum of the
 * column labels and types, and timings.  It exists so the same query can be compared across database versions
 * without keeping or logging any row.  Each row is hashed on its own and the hashes are summed, so row order does
 * not matter, but duplicate rows and NULL vs. empty values do.
 */
public final class ResultSetDigest {

    private final long rows;
    private final long checksum;
    private final long columnsChecksum;
    private final long millisToFirstRow;
    private final long millisTotal;

    private ResultSetDigest(long rows, long checksum, long columnsChecksum, long millisToFirstRow, long millisTotal) {
        this.rows = rows;
        this.checksum = checksum;
        this.columnsChecksum = columnsChecksum;
        this.millisToFirstRow = millisToFirstRow;
        this.millisTotal = millisTotal;
    }

    /**
     * Reads every row of the result set, keeping none.  Timings are measured from startNanos, which the caller
     * takes (System.nanoTime()) just before executing the query.
     */
    static ResultSetDigest of(ResultSet rs, long startNanos) throws SQLException {
        ResultSetMetaData md = rs.getMetaData();
        int columnCount = md.getColumnCount();

        StringBuilder columns = new StringBuilder();
        for (int i = 1; i <= columnCount; i++) {
            columns.append(escape(md.getColumnLabel(i))).append('\t').append(escape(md.getColumnTypeName(i)));
            columns.append('\n');
        }
        long columnsChecksum = hash(columns.toString());

        long rows = 0;
        long checksum = 0;
        long millisToFirstRow = -1;
        StringBuilder row = new StringBuilder();
        while (rs.next()) {
            if (rows == 0) {
                millisToFirstRow = millisSince(startNanos);
            }
            rows++;
            row.setLength(0);
            for (int i = 1; i <= columnCount; i++) {
                if (i > 1) {
                    row.append('\t');
                }
                Object value = rs.getObject(i);
                row.append(value == null ? "\\N" : escape(asText(value)));
            }
            checksum += hash(row.toString());  // wrapping sum, so order does not matter
        }
        return new ResultSetDigest(rows, checksum, columnsChecksum, millisToFirstRow, millisSince(startNanos));
    }

    /** Binary values print as lowercase hex; their default toString ([B@hash) differs on every run. */
    private static String asText(Object value) {
        if (value instanceof byte[]) {
            byte[] bytes = (byte[]) value;
            StringBuilder hex = new StringBuilder(bytes.length * 2);
            for (byte b : bytes) {
                hex.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
            }
            return hex.toString();
        }
        return String.valueOf(value);
    }

    /** Escapes backslash, tab and newline so that a value cannot be confused with a separator or with NULL (\N). */
    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n");
    }

    /** The first 8 bytes of the SHA-256 of the text, as a long. */
    private static long hash(String text) {
        try {
            byte[] sha = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            long result = 0;
            for (int i = 0; i < 8; i++) {
                result = (result << 8) | (sha[i] & 0xff);
            }
            return result;
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static long millisSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    public long getRows() {
        return rows;
    }

    /** 16 lowercase hex characters. */
    public String getChecksum() {
        return String.format("%016x", checksum);
    }

    /** 16 lowercase hex characters, over the column labels and JDBC type names in order. */
    public String getColumnsChecksum() {
        return String.format("%016x", columnsChecksum);
    }

    /** Milliseconds from the start to the first row, or -1 when there are no rows. */
    public long getMillisToFirstRow() {
        return millisToFirstRow;
    }

    public long getMillisTotal() {
        return millisTotal;
    }
}

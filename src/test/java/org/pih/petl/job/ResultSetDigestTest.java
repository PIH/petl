package org.pih.petl.job;

import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class ResultSetDigestTest {

    private static ResultSetDigest digest(String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection("jdbc:h2:mem:");
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(sql)) {
            return ResultSetDigest.of(rs, System.nanoTime());
        }
    }

    @Test
    public void testSameRowsInAnyOrderGiveSameChecksum() throws SQLException {
        ResultSetDigest a = digest("select * from (values (1,'a'),(2,'b')) t(id,v)");
        ResultSetDigest b = digest("select * from (values (2,'b'),(1,'a')) t(id,v)");
        assertEquals(a.getChecksum(), b.getChecksum());
        assertEquals(2, a.getRows());
        assertEquals(16, a.getChecksum().length());
    }

    @Test
    public void testDuplicatesAndNullsChangeChecksum() throws SQLException {
        ResultSetDigest one = digest("select * from (values (1,'a')) t(id,v)");
        ResultSetDigest two = digest("select * from (values (1,'a'),(1,'a')) t(id,v)");
        assertNotEquals(one.getChecksum(), two.getChecksum());

        String isNull = digest("select cast(1 as int) id, cast(null as varchar) v").getChecksum();
        String text = digest("select cast(1 as int) id, 'NULL' v").getChecksum();
        String empty = digest("select cast(1 as int) id, '' v").getChecksum();
        assertNotEquals(isNull, text);
        assertNotEquals(isNull, empty);
        assertNotEquals(text, empty);
    }

    @Test
    public void testColumnTypesChecksum() throws SQLException {
        ResultSetDigest i = digest("select cast(1 as int) x");
        ResultSetDigest l = digest("select cast(1 as bigint) x");
        assertEquals(i.getChecksum(), l.getChecksum());
        assertNotEquals(i.getColumnsChecksum(), l.getColumnsChecksum());
        assertEquals(16, i.getColumnsChecksum().length());
    }

    @Test
    public void testBinaryColumnsChecksumIsStable() throws SQLException {
        String sql = "select cast(X'cafe01' as varbinary(8)) b";
        assertEquals(digest(sql).getChecksum(), digest(sql).getChecksum());
        assertNotEquals(digest(sql).getChecksum(), digest("select cast(X'cafe02' as varbinary(8)) b").getChecksum());
    }

    @Test
    public void testEmptyResult() throws SQLException {
        ResultSetDigest a = digest("select 1 x where 1 = 0");
        ResultSetDigest b = digest("select 2 x where 1 = 0");
        assertEquals(0, a.getRows());
        assertEquals(-1, a.getMillisToFirstRow());
        assertEquals(a.getChecksum(), b.getChecksum());
    }
}

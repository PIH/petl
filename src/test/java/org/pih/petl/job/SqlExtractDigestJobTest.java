package org.pih.petl.job;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.pih.petl.SpringRunnerTest;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit4.SpringRunner;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Tests the SqlExtractDigestJob
 */
@RunWith(SpringRunner.class)
@SpringBootTest
@TestPropertySource(properties = {"petl.jobDir = src/test/resources/configuration/jobs/extractdigest"})
public class SqlExtractDigestJobTest extends BasePetlTest {

    static {
        SpringRunnerTest.setupEnvironment();
    }

    private Logger jobLogger;
    private ListAppender<ILoggingEvent> appender;
    private Level originalLevel;

    @Override
    List<String> getTablesCreated() {
        return Collections.singletonList("encounter_types");
    }

    @Before
    public void attachAppender() {
        jobLogger = (Logger) LoggerFactory.getLogger(SqlExtractDigestJob.class);
        originalLevel = jobLogger.getLevel();
        jobLogger.setLevel(Level.INFO);
        appender = new ListAppender<>();
        appender.start();
        jobLogger.addAppender(appender);
    }

    @After
    public void detachAppender() {
        jobLogger.detachAppender(appender);
        jobLogger.setLevel(originalLevel);
    }

    /**
     * @return the fields of the one PETL-EXTRACT-DIGEST line logged so far, with empty trailing fields kept
     */
    private String[] digestFields() {
        List<String> lines = new ArrayList<>();
        for (ILoggingEvent event : appender.list) {
            if (event.getFormattedMessage().startsWith("PETL-EXTRACT-DIGEST")) {
                lines.add(event.getFormattedMessage());
            }
        }
        Assert.assertEquals(1, lines.size());
        String[] fields = lines.get(0).split("\t", -1);
        Assert.assertEquals(10, fields.length);
        return fields;
    }

    /**
     * @return the fields of each PETL-STATEMENT-DIGEST line logged so far, in order
     */
    private List<String[]> statementFields() {
        List<String[]> lines = new ArrayList<>();
        for (ILoggingEvent event : appender.list) {
            if (event.getFormattedMessage().startsWith("PETL-STATEMENT-DIGEST")) {
                String[] fields = event.getFormattedMessage().split("\t", -1);
                Assert.assertEquals(5, fields.length);
                lines.add(fields);
            }
        }
        return lines;
    }

    @Test
    public void testEachStatementIsTimedWithItsStartAndNoQuotedValues() throws Exception {
        // slowContext.sql sleeps half a second before the query
        executeJob("jobSlowContext.yml");
        List<String[]> statements = statementFields();
        Assert.assertEquals(2, statements.size());
        Assert.assertEquals("slow-context", statements.get(0)[1]);
        Assert.assertEquals("1", statements.get(0)[2]);
        Assert.assertTrue("ms " + statements.get(0)[3], Long.parseLong(statements.get(0)[3]) >= 500);
        Assert.assertEquals("do sleep(0.5)", statements.get(0)[4]);
        Assert.assertEquals("2", statements.get(1)[2]);
        Assert.assertTrue(Long.parseLong(statements.get(1)[3]) < 500);
        Assert.assertEquals("select * from encounter_type", statements.get(1)[4]);

        appender.list.clear();
        executeJob("job.yml");
        Assert.assertEquals("set @locale = ?", statementFields().get(0)[4]);
    }

    @Test
    public void testFailingStatementGetsNoStatementLine() throws Exception {
        executeJob("jobError.yml");
        Assert.assertEquals("error", digestFields()[2]);
        for (String[] fields : statementFields()) {
            Assert.assertFalse(fields[4], fields[4].contains("nosuchcol"));
        }
    }

    @Test
    public void testSummariseCollapsesWhitespaceHidesQuotedStringsAndCuts() {
        Assert.assertEquals("update t set a = ? where b = ? and c = ?",
                SqlExtractDigestJob.summarise("update t\n\tset a = 'Jean''s'\n where b = \"x\\\"y\" and c = 'it\\'s'"));
        Assert.assertEquals("select ?", SqlExtractDigestJob.summarise("select 'never closed\nJean"));
        // A quote mark in a comment must not shift the pairing of the quotes after it.
        Assert.assertEquals("select a, b from t where name = ?",
                SqlExtractDigestJob.summarise("select a, -- don't\n b from t where name = 'Jean Pierre'"));
        Assert.assertEquals("select a, b from t where name = ?",
                SqlExtractDigestJob.summarise("select a, # don't\n b from t where name = 'Jean Pierre'"));
        Assert.assertEquals("select a, b from t where name = ?",
                SqlExtractDigestJob.summarise("select a, /* it's */ b from t where name = 'Jean Pierre'"));
        Assert.assertEquals("select ?", SqlExtractDigestJob.summarise("select '-- not a comment'"));
        Assert.assertEquals("select 1 - -1", SqlExtractDigestJob.summarise("select 1 - -1"));
        Assert.assertEquals("select 1", SqlExtractDigestJob.summarise("select 1 /* never closed 'Jean"));
        String longStatement = "select " + String.join(", ", Collections.nCopies(100, "column_name"));
        Assert.assertEquals(SqlExtractDigestJob.STATEMENT_LENGTH, SqlExtractDigestJob.summarise(longStatement).length());
    }

    @Test
    public void testDigestLogsRowsAndChecksum() throws Exception {
        executeJob("job.yml");
        String[] first = digestFields();
        Assert.assertEquals("encounter-types", first[1]);
        Assert.assertEquals("ok", first[2]);
        Assert.assertEquals("62", first[3]);
        Assert.assertTrue(first[4].matches("[0-9a-f]{16}"));
        Assert.assertTrue(first[5].matches("[0-9a-f]{16}"));
        Assert.assertEquals("", first[8]);
        Assert.assertTrue(first[9].matches("[0-9]+"));

        appender.list.clear();
        executeJob("job.yml");
        String[] second = digestFields();
        // the same apart from the times
        Assert.assertEquals(first[2], second[2]);
        Assert.assertEquals(first[3], second[3]);
        Assert.assertEquals(first[4], second[4]);
        Assert.assertEquals(first[5], second[5]);
    }

    @Test
    public void testExtractTimeCountsTheContextStatementsAndQueryTimeDoesNot() throws Exception {
        // slowContext.sql sleeps half a second before the query
        executeJob("jobSlowContext.yml");
        String[] fields = digestFields();
        Assert.assertEquals("ok", fields[2]);
        long msTotal = Long.parseLong(fields[6]);
        long msExtract = Long.parseLong(fields[9]);
        Assert.assertTrue("ms_extract " + msExtract, msExtract >= 500);
        Assert.assertTrue("ms_total " + msTotal, msTotal < 500);
    }

    @Test
    public void testConditionalFalseLogsSkipped() throws Exception {
        executeJob("jobConditionalFalse.yml");
        String[] fields = digestFields();
        Assert.assertEquals("encounter-types", fields[1]);
        Assert.assertEquals("skipped", fields[2]);
        Assert.assertEquals("", fields[3]);
        Assert.assertEquals("", fields[9]);
    }

    @Test
    public void testErrorIsLoggedSanitisedAndDoesNotThrow() throws Exception {
        executeJob("jobError.yml");
        String[] fields = digestFields();
        Assert.assertEquals("bad-query", fields[1]);
        Assert.assertEquals("error", fields[2]);
        Assert.assertTrue(fields[8], fields[8].contains("Unknown column"));
        Assert.assertFalse(fields[8], fields[8].contains("'"));
        Assert.assertTrue(fields[8].endsWith("?"));
    }

    @Test
    public void testNoLoadSectionNeeded() throws Exception {
        executeJob("job.yml");
        Assert.assertEquals("ok", digestFields()[2]);
        verifyTableDoesNotExist("encounter_types");
    }

    @Test
    public void testFailingConditionalIsLoggedAsErrorAndDoesNotThrow() throws Exception {
        executeJob("jobConditionalError.yml");
        String[] fields = digestFields();
        Assert.assertEquals("bad-conditional", fields[1]);
        Assert.assertEquals("error", fields[2]);
        Assert.assertFalse(fields[8], fields[8].contains("Jean"));
        Assert.assertTrue(fields[8].endsWith("?"));
    }

    @Test
    public void testConfigurationErrorsStillThrow() throws Exception {
        Assert.assertNotNull(executeJobAndReturnException("jobNoQuery.yml"));
        Assert.assertNotNull(executeJobAndReturnException("jobNoLabel.yml"));
    }

    @Test
    public void testSanitiseCutsAtFirstSingleOrDoubleQuote() {
        String doubleQuoted = SqlExtractDigestJob.sanitise(new RuntimeException("For input string: \"Jean\" in row"));
        Assert.assertEquals("For input string: ?", doubleQuoted);
        String singleQuoted = SqlExtractDigestJob.sanitise(new RuntimeException("Duplicate entry 'Jean' for key \"x\""));
        Assert.assertEquals("Duplicate entry ?", singleQuoted);
        String doubleFirst = SqlExtractDigestJob.sanitise(new RuntimeException("Bad \"Jean's\" value"));
        Assert.assertEquals("Bad ?", doubleFirst);
    }
}

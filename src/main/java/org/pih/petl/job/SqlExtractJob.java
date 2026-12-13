package org.pih.petl.job;

import org.apache.commons.dbutils.DbUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang.time.StopWatch;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.pih.petl.ApplicationConfig;
import org.pih.petl.DockerConnector;
import org.pih.petl.PetlException;
import org.pih.petl.PhaseTimer;
import org.pih.petl.SqlUtils;
import org.pih.petl.api.JobExecution;
import org.pih.petl.job.config.DataSource;
import org.pih.petl.job.config.JobConfigReader;
import org.springframework.beans.factory.annotation.Autowired;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * Base for PetlJobs that extract a result set from a source SQL DB.  This does the set-up every such job shares
 * (source container, connection check, conditional, context + query) and the extract itself.  What happens around
 * the extract, and to the result set, is up to the subclass.
 */
public abstract class SqlExtractJob implements PetlJob {

    protected final Log log = LogFactory.getLog(getClass());

    @Autowired
    ApplicationConfig applicationConfig;

    /**
     * What a job needs to share between the base class and its subclass
     */
    public static class ExtractContext {

        private final JobExecution jobExecution;
        private final JobConfigReader configReader;
        private final PhaseTimer timer;
        private final List<String> containersStarted = new ArrayList<>();
        private DataSource sourceDatasource;

        public ExtractContext(JobExecution jobExecution, JobConfigReader configReader, PhaseTimer timer) {
            this.jobExecution = jobExecution;
            this.configReader = configReader;
            this.timer = timer;
        }

        public JobExecution getJobExecution() {
            return jobExecution;
        }

        public JobConfigReader getConfigReader() {
            return configReader;
        }

        public PhaseTimer getTimer() {
            return timer;
        }

        public DataSource getSourceDatasource() {
            return sourceDatasource;
        }

        /**
         * @return the names of the containers started for this job, which are stopped when it ends.  A subclass adds
         * the containers it starts, such as a target's.
         */
        public List<String> getContainersStarted() {
            return containersStarted;
        }
    }

    /**
     * Receives the result set of the extract's final statement
     */
    @FunctionalInterface
    public interface ResultSetHandler {

        /**
         * @param rs the result set, which the extract closes afterwards
         * @param queryStartNanos System.nanoTime() just before the query was executed
         */
        void handle(ResultSet rs, long queryStartNanos) throws Exception;
    }

    /**
     * Does everything around the extract, in the order the job needs, and calls extract() for the extract itself.
     * @param query the extract.context statements followed by the extract.query
     */
    protected abstract void run(ExtractContext ctx, String query) throws Exception;

    /**
     * Called instead of run() when extract.conditional is false
     */
    protected void onSkipped(ExtractContext ctx) {
    }

    /**
     * Called when anything fails after the set-up starts, including run().  The default rethrows.
     */
    protected void onFailure(ExtractContext ctx, Exception e) throws Exception {
        throw e;
    }

    /**
     * Called after each statement of the extract has run, the query included (its time then covers reading the
     * result set through the handler).  Not called for a statement that fails.  The default does nothing.
     * @param number the statement's position in the extract, from 1
     */
    protected void onStatementTimed(ExtractContext ctx, int number, String sqlStatement, long millis) {
    }

    /**
     * @see PetlJob
     */
    @Override
    public final void execute(final JobExecution jobExecution) throws Exception {

        log.debug("Executing " + getClass().getSimpleName());
        PhaseTimer timer = new PhaseTimer();
        timer.start("setup");
        JobConfigReader configReader = new JobConfigReader(applicationConfig, jobExecution.getJobConfig());
        ExtractContext ctx = new ExtractContext(jobExecution, configReader, timer);
        try {
            // Get source datasource
            DataSource sourceDatasource = configReader.getDataSource("extract", "datasource");
            ctx.sourceDatasource = sourceDatasource;
            if (sourceDatasource.startContainerIfNecessary()) {
                ctx.containersStarted.add(sourceDatasource.getContainerName());
            }
            String extractConnectionError = sourceDatasource.getConnectionError();
            if (extractConnectionError != null) {
                throw new PetlException("Unable to connect to datasource: " + configReader.getString("extract", "datasource") +
                        " (" + sourceDatasource.describe() + "): " + extractConnectionError);
            }

            // Get any conditional, and execute against the source datasource.  If this returns false, skip execution
            String conditional = configReader.getString("extract", "conditional");
            if (StringUtils.isNotEmpty(conditional)) {
                if (!sourceDatasource.getBooleanResult(conditional)) {
                    log.debug("Conditional returned false, skipping");
                    onSkipped(ctx);
                    return;
                }
            }

            // Get source query
            String sourceQuery = configReader.getRequiredFileContents("extract", "query");
            String sourceContextStatements = configReader.getFileContents("extract", "context");
            if (sourceContextStatements != null) {
                sourceQuery = sourceContextStatements + System.lineSeparator() + sourceQuery;
            }

            run(ctx, sourceQuery);
        }
        catch (Exception e) {
            onFailure(ctx, e);
        }
        finally {
            DockerConnector.stopContainers(ctx.containersStarted);
        }
    }

    /**
     * Executes the query's statements against the source, and passes the result set of the last one to the handler.
     * The source is always rolled back, since the statements are only expected to read.
     * @param adjustSelect changes the last statement before it is run, eg. to add columns.  May be null.
     */
    protected final void extract(ExtractContext ctx, String query, UnaryOperator<String> adjustSelect, ResultSetHandler handler) throws Exception {
        DataSource sourceDatasource = ctx.sourceDatasource;
        PhaseTimer timer = ctx.timer;
        try (Connection sourceConnection = sourceDatasource.openConnection()) {

            boolean originalSourceAutoCommit = sourceConnection.getAutoCommit();

            try {
                sourceConnection.setAutoCommit(false); // We intend to rollback changes to source after querying DB

                // Parse the source query into statements
                List<String> stmts = SqlUtils.parseSqlIntoStatements(query, ";");
                log.trace("Parsed extract query into " + stmts.size() + " statements");

                // Iterate over each statement, and execute.  The final statement is expected to select the data out.
                int number = 0;
                for (Iterator<String> sqlIterator = stmts.iterator(); sqlIterator.hasNext(); ) {
                    String sqlStatement = sqlIterator.next();
                    Statement statement = null;
                    number++;
                    long statementStartNanos = System.nanoTime();
                    try {
                        log.trace("Executing: " + sqlStatement);
                        StopWatch sw = new StopWatch();
                        sw.start();
                        if (sqlIterator.hasNext()) {
                            timer.start("extract prep");
                            statement = sourceConnection.createStatement();
                            statement.execute(sqlStatement);
                            log.trace("Statement executed");
                        } else {
                            log.trace("This is the last statement, treat it as the extraction query");

                            if (adjustSelect != null) {
                                sqlStatement = adjustSelect.apply(sqlStatement);
                            }
                            log.trace("Executing SQL extraction");
                            log.trace(sqlStatement);

                            statement = sourceConnection.prepareStatement(
                                    sqlStatement, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY
                            );
                            if ("mysql".equals(sourceDatasource.getDatabaseType())) {
                                statement.setFetchSize(Integer.MIN_VALUE);
                            }

                            ResultSet resultSet = null;
                            try {
                                timer.start("query to first row");
                                long queryStartNanos = System.nanoTime();
                                resultSet = ((PreparedStatement) statement).executeQuery();
                                if (resultSet == null) {
                                    throw new PetlException("Invalid SQL extraction, no result set found");
                                }
                                handler.handle(resultSet, queryStartNanos);
                            } finally {
                                DbUtils.closeQuietly(resultSet);
                            }
                        }
                        sw.stop();
                        log.trace("Statement executed in: " + sw);
                        onStatementTimed(ctx, number, sqlStatement, (System.nanoTime() - statementStartNanos) / 1_000_000);
                    } finally {
                        DbUtils.closeQuietly(statement);
                    }
                }
            } finally {
                try {
                    sourceConnection.rollback();
                } catch (Exception e) {
                    log.debug("An error occurred during source connection rollback", e);
                }
                try {
                    sourceConnection.setAutoCommit(originalSourceAutoCommit);
                } catch (Exception e) {
                    log.debug("An error occurred setting the source connection autocommit", e);
                }
            }
        }
    }
}

package fr.razanakoto.dimby.dump.batch.bulk;

import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.List;

@Configuration
public class BulkBatchConfig {

    @Bean
    public BulkInsertNativePostgres copy(@Qualifier("targetDataSource") DataSource dataSource) {
        var before = List.of(
                "SET synchronous_commit = OFF",
                "SET work_mem = '256MB'",
                "SET maintenance_work_mem = '1GB'",
                "SET timezone = 'UTC'",
                "ALTER TABLE tuser SET UNLOGGED",
                "TRUNCATE TABLE tuser",
                "ALTER TABLE tuser DISABLE TRIGGER ALL",
                "ALTER TABLE tuser DROP CONSTRAINT IF EXISTS tuser_pkey",
                "DROP INDEX IF EXISTS idx_tuser_id_created_at"
        );
        var query = "COPY " +
                "tuser (id, lastname, firstname, birthdate, hobbies, original_id, created_at) " +
                "FROM STDIN WITH (" +
                "FORMAT csv, " +
                "DELIMITER '|', " +
                "QUOTE '\"'," +
                "ESCAPE '\"'," +
                "NULL ''," +
                "HEADER true" +
                ");";
        var after = List.of(
                "ALTER TABLE tuser ENABLE TRIGGER ALL",
                "ALTER TABLE tuser ADD CONSTRAINT tuser_pkey PRIMARY KEY (id)",
                "ALTER TABLE tuser SET LOGGED",
                "ANALYZE tuser"
        );

        return new BulkInsertNativePostgres.BulkInsertNativePostgresBuilder()
                .dataSource(dataSource)
                .filePath(Path.of("/Users/dimby/Downloads/dump/user.csv.zst"))
                .query(query)
                .before(before)
                .after(after)
                .build();
    }

    @Bean
    public BulkInsertNativePostgres copyFreeze(@Qualifier("targetDataSource") DataSource dataSource) {
        var before = List.of(
                "SET synchronous_commit = OFF",
                "SET work_mem = '256MB'",
                "SET maintenance_work_mem = '1GB'",
                "SET timezone = 'UTC'",
                "TRUNCATE TABLE tuser",
                "ALTER TABLE tuser DISABLE TRIGGER ALL",
                "ALTER TABLE tuser DROP CONSTRAINT IF EXISTS tuser_pkey",
                "DROP INDEX IF EXISTS idx_tuser_id_created_at"
        );
        var query = "COPY " +
                "tuser (id, lastname, firstname, birthdate, hobbies, original_id, created_at) " +
                "FROM STDIN WITH (" +
                "FORMAT csv, " +
                "DELIMITER '|', " +
                "QUOTE '\"'," +
                "ESCAPE '\"'," +
                "NULL ''," +
                "HEADER true," +
                "FREEZE" +
                ");";
        var after = List.of(
                "ALTER TABLE tuser ENABLE TRIGGER ALL",
                "ALTER TABLE tuser ADD CONSTRAINT tuser_pkey PRIMARY KEY (id)",
                "ANALYZE tuser"
        );

        return new BulkInsertNativePostgres.BulkInsertNativePostgresBuilder()
                .dataSource(dataSource)
                .filePath(Path.of("/Users/dimby/Downloads/dump/user.csv.zst"))
                .query(query)
                .before(before)
                .after(after)
                .build();
    }

    @Bean
    public Step copyStep(
            JobRepository jobRepository,
            @Qualifier("targetTxManager") PlatformTransactionManager transactionManager,
            BulkInsertNativePostgres copy) {
        return new StepBuilder("copyStep", jobRepository)
                .tasklet(copy, transactionManager)
                .build();
    }

    @Bean
    public Step copyFreezeStep(
            JobRepository jobRepository,
            @Qualifier("targetTxManager") PlatformTransactionManager transactionManager,
            BulkInsertNativePostgres copyFreeze) {
        return new StepBuilder("copyFreezeStep", jobRepository)
                .tasklet(copyFreeze, transactionManager)
                .build();
    }


    ///
    /// export
    ///
    ///

    @Bean
    public BulkExportNativePostgres taskletExportPg(@Qualifier("sourceDataSource") DataSource dataSource) {
        String query = "COPY " +
                "tuser (id, lastname, firstname, birthdate, hobbies, original_id, created_at) " +
                "TO STDOUT WITH (" +
                "FORMAT csv, " +
                "DELIMITER '|', " +
                "HEADER true" +
                ");";
        return new BulkExportNativePostgres(dataSource,
                Path.of("/Users/dimby/Downloads/dump/user.csv.zst"),
                query
        );
    }


    @Bean
    public Step exportPgStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            BulkExportNativePostgres tasklet) {
        return new StepBuilder("exportPgStep", jobRepository)
                .tasklet(tasklet, transactionManager)
                .build();
    }
}

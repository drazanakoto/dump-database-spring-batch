package fr.razanakoto.dimby.dump.batch.user;

import com.github.luben.zstd.ZstdInputStream;
import org.jspecify.annotations.Nullable;
import org.postgresql.copy.CopyManager;
import org.postgresql.core.BaseConnection;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.StepContribution;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.jdbc.datasource.DataSourceUtils;

import javax.sql.DataSource;
import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;

public class BulkInsertNativePostgres implements Tasklet {

    private final DataSource dataSource;
    private final Path filePath;
    private final String query;

    public BulkInsertNativePostgres(DataSource dataSource, Path filePath, String query) {
        this.dataSource = dataSource;
        this.query = query;
        this.filePath = filePath;
    }

    @Override
    public @Nullable RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) throws Exception {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        conn.setAutoCommit(false);
        BaseConnection pgConn =
                conn.unwrap(BaseConnection.class);
        CopyManager copyManager = new CopyManager(pgConn);

        try (ZstdInputStream in = new ZstdInputStream(new BufferedInputStream(Files.newInputStream(filePath)))) {
            copyManager.copyIn(query, in);
        }
        return RepeatStatus.FINISHED;
    }
}

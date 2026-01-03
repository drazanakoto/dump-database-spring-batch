package fr.razanakoto.dimby.dump.batch.bulk;

import com.github.luben.zstd.ZstdInputStream;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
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
import java.sql.Statement;
import java.util.List;

@Slf4j
@Builder
@AllArgsConstructor
public class BulkInsertNativePostgres implements Tasklet {

    private final DataSource dataSource;
    private final Path filePath;
    private final String query;
    private final List<String> before;
    private final List<String> after;

    @Override
    public @Nullable RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) throws Exception {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        conn.setAutoCommit(false);
        BaseConnection pgConn = conn.unwrap(BaseConnection.class);
        CopyManager copyManager = new CopyManager(pgConn);

        try (Statement stmt = conn.createStatement()) {
            for (String sql : before) {
                log.info("Executing {}", sql);
                stmt.execute(sql);
            }
        }

        long count;
        try (ZstdInputStream in = new ZstdInputStream(new BufferedInputStream(Files.newInputStream(filePath)))) {
            count = copyManager.copyIn(query, in);
        }

        try (Statement stmt = conn.createStatement()) {
            for (String sql : after) {
                log.info("Executing {}", sql);
                stmt.execute(sql);
            }
        }

        conn.commit();
        contribution.incrementWriteCount(count);
        return RepeatStatus.FINISHED;
    }
}

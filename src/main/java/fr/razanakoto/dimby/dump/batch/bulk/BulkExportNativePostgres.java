package fr.razanakoto.dimby.dump.batch.bulk;

import com.github.luben.zstd.ZstdOutputStream;
import org.jspecify.annotations.Nullable;
import org.postgresql.copy.CopyManager;
import org.postgresql.core.BaseConnection;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.StepContribution;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.jdbc.datasource.DataSourceUtils;

import javax.sql.DataSource;
import java.io.BufferedOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;

public class BulkExportNativePostgres implements Tasklet {

    private final DataSource dataSource;
    private final Path filePath;
    private final String query;

    public BulkExportNativePostgres(DataSource dataSource, Path filePath, String query) {
        this.dataSource = dataSource;
        this.query = query;
        this.filePath = filePath;
    }

    @Override
    public @Nullable RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) throws Exception {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        BaseConnection pgConn =
                conn.unwrap(BaseConnection.class);
        CopyManager copyManager = new CopyManager(pgConn);
        try (ZstdOutputStream out = new ZstdOutputStream(new BufferedOutputStream(Files.newOutputStream(filePath)))) {
            out.setLevel(3);
            out.setWorkers(4);
            copyManager.copyOut(query, out);
        }
        return RepeatStatus.FINISHED;
    }
}

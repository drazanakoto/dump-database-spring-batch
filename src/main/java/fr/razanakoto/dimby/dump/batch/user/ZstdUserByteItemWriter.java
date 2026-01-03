package fr.razanakoto.dimby.dump.batch.user;

import com.github.luben.zstd.ZstdOutputStream;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.*;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

@Slf4j
@Qualifier("zstdCsvItemWriter")
@StepScope
@Component
public class ZstdUserByteItemWriter implements ItemStreamWriter<byte[]> {

    private ZstdOutputStream zstd;
    private final int BLOCK_SIZE = 512 * 1024;
    private long MAX_ENTRY = 4_000_000;
    private int part = 0;
    private long count = 0;

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        newDataFile();
    }

    @Override
    public void write(Chunk<? extends byte[]> items) throws IOException {
        for (byte[] item : items) {
            if (count >= MAX_ENTRY) {
                newDataFile();
            }
            zstd.write(item);
            count++;
        }
    }

    @Override
    public void close() throws ItemStreamException {
        try {
            Objects.requireNonNull(zstd);
            zstd.close();
        } catch (IOException e) {
            log.error("Error closing file", e);
            throw new ItemStreamException(e);
        }
    }

    /**
     *
     * @throws ItemStreamException
     */
    private void newDataFile() throws ItemStreamException {
        try {
            if (zstd != null) {
                close();
            }

            var out = new BufferedOutputStream(
                    Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user_%05d.csv.zst".formatted(part))),
                    BLOCK_SIZE
            );
            zstd = new ZstdOutputStream(out);
            zstd.setLevel(3);
            zstd.setWorkers(4);

            count = 0;
            part++;
        } catch (IOException e) {
            log.error("Error opening new file", e);
            throw new ItemStreamException(e);
        }
    }
}

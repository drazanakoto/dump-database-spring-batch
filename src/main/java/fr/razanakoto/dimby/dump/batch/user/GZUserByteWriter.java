package fr.razanakoto.dimby.dump.batch.user;

import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStreamWriter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.GZIPOutputStream;

@Qualifier("gzCsvItemWriter")
@Component
@StepScope
public class GZUserByteWriter implements ItemStreamWriter<byte[]> {

    private OutputStream out;

    @Override
    public void open(ExecutionContext executionContext) {
        try {
            out = new GZIPOutputStream(
                    new BufferedOutputStream(
                            Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user.csv.gz"))),
                    512 * 1024
            );
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void write(Chunk<? extends byte[]> chunk) throws Exception {
        for (byte[] bytes : chunk.getItems()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        try {
            out.close();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}

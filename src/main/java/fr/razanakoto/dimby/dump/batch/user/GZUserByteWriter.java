package fr.razanakoto.dimby.dump.batch.user;

import org.springframework.batch.core.annotation.AfterStep;
import org.springframework.batch.core.annotation.BeforeStep;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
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
public class GZUserByteWriter implements ItemWriter<byte[]> {

    private OutputStream out;

    @BeforeStep
    public void open() throws IOException {
        out = new GZIPOutputStream(
                new BufferedOutputStream(
                        Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user.csv.gz"))),
                512 * 1024
        );
    }

    @Override
    public void write(Chunk<? extends byte[]> chunk) throws Exception {
        for (byte[] bytes : chunk.getItems()) {
            out.write(bytes);
        }
    }

    @AfterStep
    public void close() throws IOException {
        out.close();
    }
}

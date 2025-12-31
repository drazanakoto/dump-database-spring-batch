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
import java.nio.file.Files;
import java.nio.file.Path;

@Qualifier("csvItemWriter")
@StepScope
@Component
public class UserByteItemWriter implements ItemWriter<byte[]> {

    private BufferedOutputStream out;
    private final int BLOCK_SIZE = 512 * 1024;

    @BeforeStep
    public void open() throws IOException {
        out = new BufferedOutputStream(
                Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user.csv")),
                BLOCK_SIZE
        );
    }

    @Override
    public void write(Chunk<? extends byte[]> items) throws IOException {
        for (byte[] item : items) {
            out.write(item);
        }
    }

    @AfterStep
    public void close() throws IOException {
        out.close();
    }
}

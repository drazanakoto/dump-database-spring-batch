package fr.razanakoto.dimby.dump.batch.user;


import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStreamException;
import org.springframework.batch.infrastructure.item.ItemStreamWriter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

@Qualifier("csvItemWriter")
@StepScope
@Component
public class UserByteItemWriter implements ItemStreamWriter<byte[]> {

    private BufferedOutputStream out;
    private final int BLOCK_SIZE = 512 * 1024;

    @Override
    public void open(ExecutionContext context) {
        try {
            out = new BufferedOutputStream(
                    Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user.csv")),
                    BLOCK_SIZE
            );
        } catch (IOException e) {
            throw new ItemStreamException(e);
        }
    }

    @Override
    public void write(Chunk<? extends byte[]> items) throws IOException {
        for (byte[] item : items) {
            out.write(item);
        }
    }

    @Override
    public void close() {
        try {
            Objects.requireNonNull(out);
            out.close();
        } catch (IOException e) {
            throw new ItemStreamException(e);
        }
    }
}

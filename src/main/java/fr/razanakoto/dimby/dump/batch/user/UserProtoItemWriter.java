package fr.razanakoto.dimby.dump.batch.user;

import fr.razanakoto.dimby.dump.proto.user.User;
import fr.razanakoto.dimby.dump.proto.user.UserDumpFooter;
import fr.razanakoto.dimby.dump.proto.user.UserDumpHeader;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.*;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@Qualifier("protoItemWriter")
@StepScope
@Component
public class UserProtoItemWriter implements ItemStreamWriter<User> {

    private BufferedOutputStream out;
    private final int BLOCK_SIZE = 512 * 1024;
    private long count = 0;

    @Override
    public void open(ExecutionContext context) {
        try {
            out = new BufferedOutputStream(
                    Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user.pb")),
                    BLOCK_SIZE
            );

            UserDumpHeader.newBuilder()
                    .setTable("tuser")
                    .setCreatedAt(System.currentTimeMillis())
                    .build()
                    .writeDelimitedTo(out);
        } catch (IOException e) {
            throw new ItemStreamException(e);
        }
    }

    @Override
    public void write(Chunk<? extends User> chunk) throws IOException {
        for (User u : chunk.getItems()) {
            u.writeDelimitedTo(out);
            count++;
        }
    }

    @Override
    public void close() {
        try {
            UserDumpFooter.newBuilder()
                    .setTotalRecords(count)
                    .build()
                    .writeDelimitedTo(out);
        } catch (IOException e) {
            throw new ItemStreamException(e);
        }

    }
}

package fr.razanakoto.dimby.dump.batch.user;


import fr.razanakoto.dimby.dump.proto.user.User;
import fr.razanakoto.dimby.dump.proto.user.UserDumpFooter;
import fr.razanakoto.dimby.dump.proto.user.UserDumpHeader;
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

@Qualifier("gzProtoItemWriter")
@Component
@StepScope
public class GZUserProtobufWriter implements ItemWriter<User> {

    private OutputStream out;
    private long count = 0;

    @BeforeStep
    public void open() throws IOException {
        out = new GZIPOutputStream(
                new BufferedOutputStream(
                        Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user.pb.gz"))));
        UserDumpHeader.newBuilder()
                .setTable("tuser")
                .setCreatedAt(System.currentTimeMillis())
                .build()
                .writeDelimitedTo(out);

    }

    @Override
    public void write(Chunk<? extends User> chunk) throws Exception {
        for (User u : chunk.getItems()) {
            u.writeDelimitedTo(out);
            count++;
        }
    }

    @AfterStep
    public void close() throws IOException {
        UserDumpFooter.newBuilder()
                .setTotalRecords(count)
                .build()
                .writeDelimitedTo(out);
        out.close();

    }
}

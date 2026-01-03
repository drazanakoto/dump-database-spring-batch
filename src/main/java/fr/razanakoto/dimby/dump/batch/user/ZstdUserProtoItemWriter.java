package fr.razanakoto.dimby.dump.batch.user;

import com.github.luben.zstd.ZstdOutputStream;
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
import java.util.Objects;

@Qualifier("zstdProtoItemWriter")
@StepScope
@Component
public class ZstdUserProtoItemWriter implements ItemStreamWriter<User> {

    private ZstdOutputStream zstd;
    private final int BLOCK_SIZE = 512 * 1024;
    private long MAX_ENTRY = 4_000_000;
    private int part = 0;
    private long count = 0;

    @Override
    public void open(ExecutionContext executionContext) {
        try {
            newDataFile();
        } catch (IOException e) {
            throw new ItemStreamException(e);
        }
    }


    @Override
    public void write(Chunk<? extends User> chunk) throws IOException {
        for (User u : chunk.getItems()) {
            if (count >= MAX_ENTRY) {
                newDataFile();
            }
            u.writeDelimitedTo(zstd);
            count++;
        }
    }

    @Override
    public void close() {
        try {
            Objects.requireNonNull(zstd);
            closeFile();
        } catch (IOException e) {
            throw new ItemStreamException(e);
        }
    }

    /**
     *
     * @throws IOException
     */
    private void newDataFile() throws IOException {
        if (zstd != null) {
            closeFile();
        }

        var out = new BufferedOutputStream(
                Files.newOutputStream(Path.of("/Users/dimby/Downloads/dump/user_%05d.pb.zst".formatted(part))),
                BLOCK_SIZE
        );
        zstd = new ZstdOutputStream(out);
        zstd.setLevel(3);
        zstd.setWorkers(4);

        UserDumpHeader.newBuilder()
                .setTable("tuser")
                .setPart(part)
                .setCreatedAt(System.currentTimeMillis())
                .build()
                .writeDelimitedTo(zstd);

        count = 0;
        part++;
    }

    private void closeFile() throws IOException {
        UserDumpFooter.newBuilder()
                .setTotalRecords(count)
                .build()
                .writeDelimitedTo(zstd);

        zstd.close();
    }
}

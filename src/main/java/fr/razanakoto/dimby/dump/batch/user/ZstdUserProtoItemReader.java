package fr.razanakoto.dimby.dump.batch.user;

import com.github.luben.zstd.ZstdInputStream;
import com.google.protobuf.Message;
import fr.razanakoto.dimby.dump.proto.user.User;
import fr.razanakoto.dimby.dump.proto.user.UserDumpHeader;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.batch.core.annotation.AfterStep;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.*;
import org.springframework.stereotype.Component;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@Component
@StepScope
@Slf4j
public class ZstdUserProtoItemReader implements ItemStreamReader<User> {

    private final int BLOCK_SIZE = 512 * 1024;
    private ZstdInputStream zstd;


    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        try {
            var inputFile = executionContext.getString("inputFile");
            zstd = new ZstdInputStream(new BufferedInputStream(
                    Files.newInputStream(Path.of(inputFile)),
                    BLOCK_SIZE
            ));
            var header = UserDumpHeader.parseDelimitedFrom(zstd);
            log.info("User dump header: {}", header);
        } catch (IOException e) {
            log.error("Error opening user dump stream", e);
            throw new ItemStreamException(e);
        }
    }

    @Override
    public @Nullable User read() throws Exception {
        Message message = User.parseDelimitedFrom(zstd);
        if (message instanceof User user) {
            return user;
        }
        return null;
    }

    @AfterStep
    public void close() throws ItemStreamException {
        try {
            if (zstd != null) {
                zstd.close();
            }
        } catch (IOException e) {
            log.error("Error closing user dump stream", e);
            throw new ItemStreamException(e);
        }
    }
}

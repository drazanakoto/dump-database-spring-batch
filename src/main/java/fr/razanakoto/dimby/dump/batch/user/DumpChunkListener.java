package fr.razanakoto.dimby.dump.batch.user;

import fr.razanakoto.dimby.dump.dto.UserDto;
import fr.razanakoto.dimby.dump.proto.user.User;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.listener.ChunkListener;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class DumpChunkListener implements ChunkListener<UserDto, User> {

    private volatile long count = 0;

    public void afterChunk(Chunk chunk) {
        count += chunk.getItems().size();
        log.info("Write {}", count);
    }
}

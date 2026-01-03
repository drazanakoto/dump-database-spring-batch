package fr.razanakoto.dimby.dump.batch.user;


import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.listener.ChunkListener;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class DumpChunkListener implements ChunkListener {

    private volatile long count = 0;

    public void afterChunk(Chunk chunk) {
        count += chunk.getItems().size();
        log.info("Write {}", count);
    }
}

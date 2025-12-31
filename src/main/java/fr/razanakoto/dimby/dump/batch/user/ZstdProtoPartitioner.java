package fr.razanakoto.dimby.dump.batch.user;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.infrastructure.item.ExecutionContext;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

@Slf4j
public class ZstdProtoPartitioner implements Partitioner {

    private final String pattern;
    private final String directory;

    public ZstdProtoPartitioner(String directory, String pattern) {
        this.pattern = pattern;
        this.directory = directory;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        Map<String, ExecutionContext> result = new HashMap<>();
        try (DirectoryStream<Path> stream =
                     Files.newDirectoryStream(Path.of(directory), pattern)) {
            int cpt = 0;
            for (Path path : stream) {
                ExecutionContext context = new ExecutionContext();
                context.putString("inputFile", path.toString());
                result.put("partition" + cpt, context);
                cpt++;
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        log.info("Partitions : {}", result);
        return result;
    }
}

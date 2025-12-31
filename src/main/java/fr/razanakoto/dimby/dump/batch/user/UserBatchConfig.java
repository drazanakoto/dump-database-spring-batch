package fr.razanakoto.dimby.dump.batch.user;

import fr.razanakoto.dimby.dump.dto.UserDto;
import fr.razanakoto.dimby.dump.dto.UserEntity;
import fr.razanakoto.dimby.dump.proto.user.User;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.batch.infrastructure.item.database.JdbcCursorItemReader;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.item.database.builder.JdbcCursorItemReaderBuilder;
import org.springframework.batch.infrastructure.item.file.FlatFileItemReader;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.task.TaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

@Configuration
public class UserBatchConfig {

    @Bean
    public JdbcCursorItemReader<UserDto> userDtoReader(@Qualifier("sourceDataSource") DataSource ds) {
        ObjectMapper ob = new ObjectMapper();
        return new JdbcCursorItemReaderBuilder<UserDto>()
                .dataSource(ds)
                .name("userDtoReader")
                .sql("select id, lastname, firstname, birthdate, hobbies, original_id, created_at from tuser")
                .verifyCursorPosition(false)
                .fetchSize(20_000)
                .rowMapper((rs, i) -> UserDto.builder()
                        .id(rs.getObject("id", UUID.class))
                        .lastname(rs.getString("lastname"))
                        .firstname(rs.getString("firstname"))
                        .birthDate(rs.getDate("birthdate").toLocalDate())
                        .hobbies(ob.readValue(rs.getString("hobbies"), new TypeReference<>() {
                        }))
                        .originalId(rs.getString("original_id"))
                        .createdAt(rs.getLong("created_at"))
                        .build())
                .build();

    }


    @Bean
    public ItemProcessor<UserDto, User> userDtoProcessor() {
        return (item) -> User.newBuilder()
                .setId(item.id().toString())
                .setLastname(item.lastname())
                .setFirstname(item.firstname())
                .setOriginalId(item.originalId())
                .setBirthDate(item.birthDate().toString())
                .addAllHobbies(item.hobbies())
                .setCreatedAt(item.createdAt())
                .build();
    }


    @Bean
    public ItemProcessor<UserDto, byte[]> userDtoToBytesProcessor() {
        ObjectMapper ob = new ObjectMapper();
        return (item) -> {
            String data = String.join(",", List.of(
                            item.id().toString(),
                            item.lastname(),
                            item.firstname(),
                            item.originalId(),
                            item.birthDate().toString(),
                            String.valueOf(item.createdAt()),
                            ob.writeValueAsString(item.hobbies())
                    )
            );
            return data.concat("\n").getBytes();
        };
    }

    @Bean
    public Step userExpoterGzProtoStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserDto> reader,
            ItemProcessor<UserDto, User> processor,
            @Qualifier("gzProtoItemWriter") ItemWriter<User> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userExpoterGzProtoStep", jobRepository)
                .<UserDto, User>chunk(10_000)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                //.listener(listener)
                .transactionManager(transactionManager)
                .build();
    }

    @Bean
    public Step userExpoterZstdProtoStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserDto> reader,
            ItemProcessor<UserDto, User> processor,
            @Qualifier("zstdProtoItemWriter") ItemWriter<User> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userExpoterZstdProtoStep", jobRepository)
                .<UserDto, User>chunk(10_000)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                //.listener(listener)
                .transactionManager(transactionManager)
                .build();
    }

    @Bean
    public Step userExpoterGzCsvStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserDto> reader,
            ItemProcessor<UserDto, byte[]> processor,
            @Qualifier("gzCsvItemWriter") ItemWriter<byte[]> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userExpoterGzCsvStep", jobRepository)
                .<UserDto, byte[]>chunk(10_000)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                //.listener(listener)
                .transactionManager(transactionManager)
                .build();
    }

    @Bean
    public Step userExpoterZstdCsvStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserDto> reader,
            ItemProcessor<UserDto, byte[]> processor,
            @Qualifier("zstdCsvItemWriter") ItemWriter<byte[]> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userExpoterZstdCsvStep", jobRepository)
                .<UserDto, byte[]>chunk(10_000)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                //.listener(listener)
                .transactionManager(transactionManager)
                .build();
    }

    @Bean
    public Step userExpoterCsvStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserDto> reader,
            ItemProcessor<UserDto, byte[]> processor,
            @Qualifier("csvItemWriter") ItemWriter<byte[]> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userExpoterCsvStep", jobRepository)
                .<UserDto, byte[]>chunk(10_000)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                //.listener(listener)
                .transactionManager(transactionManager)
                .build();
    }

    @Bean
    public Step userExpoterProtoStep(
            JobRepository jobRepository,
            @Qualifier("sourceTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserDto> reader,
            ItemProcessor<UserDto, User> processor,
            @Qualifier("protoItemWriter") ItemWriter<User> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userExpoterProtoStep", jobRepository)
                .<UserDto, User>chunk(10_000)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                //.listener(listener)
                .transactionManager(transactionManager)
                .build();
    }


    @Bean
    public ItemWriter<UserEntity> itemWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<UserEntity>()
                .dataSource(dataSource)
                .sql("INSERT INTO tuser (id, original_id, lastname, firstname, birthdate, created_at, hobbies) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .itemPreparedStatementSetter((item, ps) -> {
                    ps.setObject(1, item.id());
                    ps.setString(2, item.originalId());
                    ps.setString(3, item.lastname());
                    ps.setString(4, item.firstname());
                    ps.setObject(5, item.birthDate());
                    ps.setLong(6, item.createdAt());
                    ps.setObject(7, item.hobbies(), Types.OTHER);

                })
                .build();
    }

    @Bean
    public Partitioner protoPartitioner() {
        return new ZstdProtoPartitioner("/Users/dimby/Downloads/dump", "user_*.pb.zst");
    }

    @Bean
    public Partitioner csvPartitioner() {
        return new ZstdProtoPartitioner("/Users/dimby/Downloads/dump", "user_*.csv.zst");
    }


    @Bean
    @StepScope
    public FlatFileItemReader<UserEntity> csvPartitionReader(@Value("#{stepExecutionContext['inputFile']}") String filePath) {
        ObjectMapper ob = new ObjectMapper();
        return new FlatFileItemReaderBuilder<UserEntity>()
                .name("partitionedReader")
                .resource(new FileSystemResource(filePath))
                .lineMapper((line, lineNumber) -> {

                    String[] tokens = line.split(",");
                    UserEntity user = UserEntity.builder()
                            .id(UUID.fromString(tokens[0]))
                            .lastname(tokens[1])
                            .firstname(tokens[2])
                            .originalId(tokens[3])
                            .birthDate(LocalDate.parse(tokens[4]))
                            .createdAt(Long.parseLong(tokens[5]))
                            .hobbies(ob.writeValueAsString(List.of(tokens[6].split(";"))))
                            .build();
                    return user;
                })
                .build();
    }

    @Bean
    public Step userImportZstdCsvStep(
            JobRepository jobRepository,
            @Qualifier("targetTxManager") PlatformTransactionManager transactionManager,
            ItemReader<UserEntity> csvPartitionReader,
            ItemWriter<UserEntity> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userImportZstdCsvStep", jobRepository)
                .<UserEntity, UserEntity>chunk(1_000)
                .reader(csvPartitionReader)
                .writer(writer)
                .listener(listener)
                .transactionManager(transactionManager)
                .build();
    }


    @Bean
    public Step userImportZstdProtoStep(
            JobRepository jobRepository,
            @Qualifier("targetTxManager") PlatformTransactionManager transactionManager,
            ItemReader<User> partitionReader,
            ItemProcessor<User, UserEntity> processor,
            ItemWriter<UserEntity> writer,
            DumpChunkListener listener) {
        return new StepBuilder("userImportZstdProtoStep", jobRepository)
                .<User, UserEntity>chunk(1_000)
                .reader(partitionReader)
                .processor(processor)
                .writer(writer)
                .listener(listener)
                .transactionManager(transactionManager)
                .build();
    }

    @Bean
    public Step partitionZstdCsvStep(JobRepository jobRepository,
                                       Partitioner csvPartitioner,
                                       Step userImportZstdCsvStep,
                                       TaskExecutor batchTaskExecutor) {
        return new StepBuilder("partitionZstdProtoStep", jobRepository)
                .partitioner(userImportZstdCsvStep.getName(), csvPartitioner)
                .step(userImportZstdCsvStep)
                .taskExecutor(batchTaskExecutor)
                .gridSize(16)
                .build();
    }

    @Bean
    public Step partitionZstdProtoStep(JobRepository jobRepository,
                                       Partitioner protoPartitioner,
                                       Step userImportZstdProtoStep,
                                       TaskExecutor batchTaskExecutor) {
        return new StepBuilder("partitionZstdProtoStep", jobRepository)
                .partitioner(userImportZstdProtoStep.getName(), protoPartitioner)
                .step(userImportZstdProtoStep)
                .taskExecutor(batchTaskExecutor)
                .gridSize(16)
                .build();
    }

    @Bean
    public Step truncateTablesStep(DataSource dataSource,
                                   JobRepository jobRepository,
                                   @Qualifier("targetTxManager") PlatformTransactionManager txManager) {

        return new StepBuilder("truncateTablesStep", jobRepository)
                .tasklet((step, chunk) -> {
                    try (Connection conn = dataSource.getConnection();
                         Statement stmt = conn.createStatement()) {
                        stmt.execute("TRUNCATE TABLE tuser CASCADE");
                        //stmt.execute("TRUNCATE TABLE events CASCADE");
                    }
                    return RepeatStatus.FINISHED;
                }, txManager)
                .build();
    }
}

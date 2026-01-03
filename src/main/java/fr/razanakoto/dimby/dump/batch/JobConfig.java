package fr.razanakoto.dimby.dump.batch;

import org.springframework.batch.core.configuration.JobRegistry;
import org.springframework.batch.core.configuration.support.MapJobRegistry;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.launch.support.TaskExecutorJobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

@Configuration
public class JobConfig {

    @Bean
    public JobRegistry jobRegistry() {
        return new MapJobRegistry();
    }

    @Bean
    public TaskExecutor batchTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(8);
        executor.setMaxPoolSize(16);
        executor.setQueueCapacity(50);
        executor.setThreadNamePrefix("batch-async-");
        executor.initialize();
        return executor;
        // return new VirtualThreadTaskExecutor("batch-async-vthread-");
    }

    @Bean
    public JobOperator asyncJobLauncher(
            JobRepository jobRepository,
            TaskExecutor batchTaskExecutor,
            JobRegistry jobRegistry
    ) throws Exception {

        TaskExecutorJobOperator launcher = new TaskExecutorJobOperator();
        launcher.setJobRepository(jobRepository);
        launcher.setTaskExecutor(batchTaskExecutor);
        launcher.setJobRegistry(jobRegistry);
        launcher.afterPropertiesSet();
        return launcher;
    }


    /**
     *
     *
     * final solution
     *
     *
     */
    @Bean
    public Job bulkImportPg(JobRepository jobRepository, Step copyStep, Step copyFreezeStep) {
        return new JobBuilder("bulkImportPg", jobRepository)
                .start(copyFreezeStep)
                .build();
    }

    @Bean
    public Job bulkExportPg(JobRepository jobRepository, Step exportPgStep) {
        return new JobBuilder("bulkExportPg", jobRepository)
                .start(exportPgStep)
                .build();
    }
}

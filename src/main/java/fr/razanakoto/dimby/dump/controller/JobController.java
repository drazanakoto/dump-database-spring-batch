package fr.razanakoto.dimby.dump.controller;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/api/job")
public class JobController {

    private final JobOperator jobOperator;
    private final Job bulkExportPg;
    private final Job bulkImportPg;

    public JobController(JobOperator asyncJobLauncher, Job bulkExportPg, Job bulkImportPg) {
        this.jobOperator = asyncJobLauncher;
        this.bulkExportPg = bulkExportPg;
        this.bulkImportPg = bulkImportPg;
    }

    @GetMapping("/start/import")
    public String startImportJob() throws Exception {
        return run(bulkImportPg);
    }

    @GetMapping("/start/export")
    public String startExportJob() throws Exception {
        return run(bulkExportPg);
    }

    public String run(Job job) throws Exception {
        JobParameters params = new JobParametersBuilder()
                .addLong("time", System.currentTimeMillis()) // param unique
                .toJobParameters();
        JobExecution jobExecution = jobOperator.start(job, params);
        return "Job '" + job.getName() + "' lancé ! Statut : " + jobExecution.getStatus();
    }
}

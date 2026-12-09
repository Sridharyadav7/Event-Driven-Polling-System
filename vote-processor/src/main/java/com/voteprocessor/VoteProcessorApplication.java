package com.voteprocessor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class VoteProcessorApplication {
    public static void main(String[] args) {
        SpringApplication.run(VoteProcessorApplication.class, args);
    }
}

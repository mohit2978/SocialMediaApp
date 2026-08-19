package com.mohit.job;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class JobPortalNotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(JobPortalNotificationServiceApplication.class, args);
    }

}

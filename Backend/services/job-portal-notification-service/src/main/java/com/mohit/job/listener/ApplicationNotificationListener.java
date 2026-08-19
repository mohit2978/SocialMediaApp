package com.mohit.job.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mohit.job.dto.event.ApplicationNoteAddedEvent;
import com.mohit.job.dto.event.ApplicationStatusChangedEvent;
import com.mohit.job.service.EmailNotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class ApplicationNotificationListener {

    private final EmailNotificationService emailNotificationService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "application.status.changed", groupId = "notification-service-group", containerFactory = "kafkaListenerContainerFactory")
    public void onStatusChanged(String payload) {
        try {
            ApplicationStatusChangedEvent event = objectMapper.readValue(payload, ApplicationStatusChangedEvent.class);
            log.info("Received status-changed event for application {}", event.getApplicationId());
            emailNotificationService.sendStatusChangeEmail(event);
        } catch (Exception e) {
            log.error("Failed to process status-change event. Payload: {}", payload, e);
        }
    }

    @KafkaListener(topics = "application.note.added", groupId = "notification-service-group", containerFactory = "kafkaListenerContainerFactory")
    public void onNoteAdded(String payload) {
        try {
            ApplicationNoteAddedEvent event = objectMapper.readValue(payload, ApplicationNoteAddedEvent.class);
            log.info("Received note-added event for application {}", event.getApplicationId());
            emailNotificationService.sendNoteAddedEmail(event);
        } catch (Exception e) {
            log.error("Failed to process note-added event. Payload: {}", payload, e);
        }
    }
}

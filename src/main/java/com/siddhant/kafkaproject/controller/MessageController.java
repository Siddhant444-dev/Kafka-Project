package com.siddhant.kafkaproject.controller;

import com.siddhant.kafkaproject.dto.MessageRequest;
import com.siddhant.kafkaproject.service.ProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    @Autowired
    private ProducerService producerService;

    @GetMapping("/checkHealth")
    public ResponseEntity<String> checkHealth(){
        return ResponseEntity.ok("Kafka Server is running");
    }

    @PostMapping("/sendMessage")
    public ResponseEntity<String> sendMessage(@RequestBody MessageRequest messageRequest){
        String messageId = UUID.randomUUID().toString();
        producerService.sendMessage(messageId, messageRequest.getMessageContent(),messageRequest.getSender());
        return ResponseEntity.ok("Message sent with message id " + messageId);
    }
}

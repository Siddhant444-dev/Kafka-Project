package com.siddhant.kafkaproject.dto;

import lombok.Data;

@Data
public class MessageRequest {
    private String messageContent;
    private String sender;
}

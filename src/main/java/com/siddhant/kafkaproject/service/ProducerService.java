package com.siddhant.kafkaproject.service;

import com.siddhant.kafkaproject.model.Message;
import org.springframework.kafka.support.SendResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class ProducerService {

    private static  final Logger logger = LoggerFactory.getLogger(ProducerService.class);
    private static final String TOPIC = "driver-location";

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public void messageRequest(Message message) {
        logger.info("Sending message to the Topic" +TOPIC);
        CompletableFuture<SendResult<String,Object>> future=kafkaTemplate.send(TOPIC, message.getId(),message);
        future.whenComplete((result,exception)->{
            if(exception!=null){
                logger.error("Failed to send message to topic "+exception.getMessage());
            }
            else{
                logger.info("Message sent with the offset"+result.getRecordMetadata().offset());
            }
        });
    }
    public void sendMessage(String messageId,String messageContent, String sender){
        Message message = new Message(messageId,messageContent,sender);
        messageRequest(message);
    }




}

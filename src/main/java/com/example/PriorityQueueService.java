package com.example;

public interface PriorityQueueService {

    void push(String queueUrl, String messageBody, int priority);

    Message pull(String queueUrl);

    void delete(String queueUrl, String receiptId);
}

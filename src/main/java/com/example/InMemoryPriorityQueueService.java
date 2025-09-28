package com.example;

import java.io.IOException;
import java.io.InputStream;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;

public class InMemoryPriorityQueueService implements PriorityQueueService {
    Map<String, PriorityBlockingQueue<PriorityMessage>> queues;
    private final long visibilityTimeout;

    public InMemoryPriorityQueueService() {
        this.queues = new ConcurrentHashMap<>();

        String propFileName = "config.properties";
        Properties confInfo = new Properties();

        try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream(propFileName)) {
            confInfo.load(inputStream);
        } catch (IOException e) {
            e.printStackTrace();
        }

        this.visibilityTimeout = Integer.parseInt(confInfo.getProperty("visibilityTimeout", "30"));
    }

    @Override
    public void push(String queueUrl, String messageBody, int priority) {
        PriorityBlockingQueue<PriorityMessage> queue = queues.get(queueUrl);

        if (queue == null) {
            queue = new PriorityBlockingQueue<>();
            queues.put(queueUrl, queue);
        }

        Message message = new Message(messageBody);
        PriorityMessage priorityMessage = new PriorityMessage(message, priority);

        queue.add(priorityMessage);
    }

    @Override
    public Message pull(String queueUrl) {
        PriorityBlockingQueue<PriorityMessage> queue = queues.get(queueUrl);
        if (queue == null || queue.isEmpty()) {
            return null;
        }

        long nowTime = System.currentTimeMillis();

        List<PriorityMessage> tempList = new ArrayList<>();
        PriorityMessage visibleMessage = null;

        while (!queue.isEmpty() && visibleMessage == null) {
            PriorityMessage priorityMessage = queue.poll();
            if (priorityMessage != null) {
                Message message = priorityMessage.getMessage();
                if (message.isVisibleAt(nowTime)) {
                    visibleMessage = priorityMessage;
                } else {
                    tempList.add(priorityMessage);
                }
            }
        }

        for (PriorityMessage priorityMessage : tempList) {
            queue.offer(priorityMessage);
        }

        if (visibleMessage == null) {
            return null;
        }

        Message message = visibleMessage.getMessage();
        message.setReceiptId(UUID.randomUUID().toString());
        message.incrementAttempts();
        message.setVisibleFrom(nowTime + TimeUnit.SECONDS.toMillis(visibilityTimeout));

        queue.add(visibleMessage);

        return new Message(message.getBody(), message.getReceiptId());
    }

    @Override
    public void delete(String queueUrl, String receiptId) {
        PriorityBlockingQueue<PriorityMessage> queue = queues.get(queueUrl);

        if (queue != null) {
            long nowTime = System.currentTimeMillis();
            queue.removeIf(priorityMessage -> {
                Message message = priorityMessage.getMessage();
                return message.getReceiptId() != null
                        && message.getReceiptId().equals(receiptId)
                        && !message.isVisibleAt(nowTime);
            });
        }
    }
}

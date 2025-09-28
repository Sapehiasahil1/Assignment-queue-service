package com.example;

public class PriorityMessage implements Comparable<PriorityMessage> {
    private Message message;
    private int priority;
    private long createdAt;

    public PriorityMessage(Message message, int priority) {
        this.message = message;
        this.priority = priority;
        this.createdAt = System.currentTimeMillis();
    }

    public Message getMessage() {
        return message;
    }

    public void setMessage(Message message) {
        this.message = message;
    }

    @Override
    public int compareTo(PriorityMessage o) {
        if (this.priority != o.priority) {
            return Integer.compare(o.priority, this.priority);
        } else {
            return Long.compare(this.createdAt, o.createdAt);
        }
    }
}

package com.persequor.model;

public class BatchEvent {

    Event event;
    int deliveryTag;

    public BatchEvent(Event event, int deliveryTag) {
        this.event = event;
        this.deliveryTag = deliveryTag;
    }

    public Event getEvent() {
        return event;
    }

    public void setEvent(Event event) {
        this.event = event;
    }

    public int getDeliveryTag() {
        return deliveryTag;
    }

    public void setDeliveryTag(int deliveryTag) {
        this.deliveryTag = deliveryTag;
    }
}

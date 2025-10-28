package com.persequor.exceptions;

public abstract class EventServiceException extends Exception {
    public EventServiceException(String message) {
        super(message);
    }
}

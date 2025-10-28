package com.persequor.broker;

import com.persequor.model.Event;
import com.persequor.model.EventAction;
import com.persequor.repository.EventRepository;
import com.persequor.repository.exceptions.EventRepositoryErrorException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.*;

import java.time.LocalDateTime;
import java.util.*;
import static org.mockito.Mockito.*;

class EventStorageListenerTest {

    @Mock
    private EventRepository repository;

    @Mock
    private EventQueue eventQueue;

    @InjectMocks
    private EventStorageListener listener;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
    }

    private Event tempEvent(UUID id, EventAction action) {
        Event e = new Event();
        e.setId(id);
        e.setEventTime(LocalDateTime.now());
        e.setRecordTime(LocalDateTime.now());
        e.setSource("persequorData");
        e.setAction(action);
        e.setTrackedItemIds(List.of("P1", "P2"));
        return e;
    }

    @Test
    void successfulEvent() throws Exception {
        Event event = tempEvent(UUID.randomUUID(), EventAction.CREATE);
        when(repository.findByUUID(event.getId())).thenReturn(Collections.emptyList());

        listener.handle(event, 1);

        verify(repository).persist(event);
        verify(eventQueue).push("statistics", event);
        verify(eventQueue).push("subscription", event);
        verify(eventQueue).acknowledge(1);
    }

    @Test
    void validatingActionOrder() throws Exception {
        Event existing = tempEvent(UUID.randomUUID(), EventAction.SEND);
        Event incoming = tempEvent(existing.getId(), EventAction.RECEIVE);
        when(repository.findByUUID(existing.getId())).thenReturn(List.of(existing));

        listener.handle(incoming, 2);

        verify(repository).persist(incoming);
        verify(eventQueue).push("statistics", incoming);
        verify(eventQueue).push("subscription", incoming);
        verify(eventQueue).acknowledge(2);
    }

    @Test
    void handlingInvalidActionOrder() throws Exception {
        Event existing = tempEvent(UUID.randomUUID(), EventAction.SEND);
        Event incoming = tempEvent(existing.getId(), EventAction.CREATE);
        when(repository.findByUUID(existing.getId())).thenReturn(List.of(existing));

        listener.handle(incoming, 3);

        verify(repository, never()).persist(any());
        verify(eventQueue).push("dead-letter-queue", incoming);
        verify(eventQueue).acknowledge(3);
    }

    @Test
    void retryEventIfFails() throws Exception {
        Event event = tempEvent(UUID.randomUUID(), EventAction.PACKAGE);
        when(repository.findByUUID(event.getId())).thenReturn(Collections.emptyList());

        doThrow(new EventRepositoryErrorException("issue with database"))
                .doThrow(new EventRepositoryErrorException("still not working"))
                .doNothing()
                .when(repository).persist(event);

        listener.handle(event, 5);

        verify(repository, times(3)).persist(event);
        verify(eventQueue).push("statistics", event);
        verify(eventQueue).push("subscription", event);
        verify(eventQueue).acknowledge(5);
        verify(eventQueue, never()).push(eq("dead-letter-queue"), eq(event));
    }

    @Test
    void sendToDeadLetterQueueIfFails() throws Exception {
        Event event = tempEvent(UUID.randomUUID(), EventAction.RECEIVE);
        when(repository.findByUUID(event.getId())).thenReturn(Collections.emptyList());
        doThrow(new EventRepositoryErrorException("issue with database")).when(repository).persist(event);

        listener.handle(event, 6);

        verify(repository, times(3)).persist(event);
        verify(eventQueue).push("dead-letter-queue", event);
        verify(eventQueue).acknowledge(6);
    }
}


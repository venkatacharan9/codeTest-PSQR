package com.persequor.broker;

import com.persequor.exceptions.ValidationException;
import com.persequor.model.Event;
import com.persequor.model.EventAction;
import com.persequor.repository.EventRepository;
import com.persequor.repository.exceptions.EventRepositoryErrorException;

import java.util.*;
import java.util.concurrent.TimeUnit;

public class EventStorageListener implements EventListener {

	private static final int MAX_RETRIES = 3;
	private static final long RETRY_DELAY_MS = 200;

	private final EventRepository repository;
	private final EventQueue eventQueue;

	public EventStorageListener(EventRepository repository, EventQueue eventQueue) {
		this.repository = repository;
		this.eventQueue = eventQueue;
	}

	@Override
	public void handle(Event incomingEvent, int deliveryTag) {
		try {
			validateEvent(incomingEvent);
			System.out.println("IncomingEvent from message broker "+incomingEvent.getId());

			persistEvent(incomingEvent);
			forwardEvent(incomingEvent);
			eventQueue.acknowledge(deliveryTag);

		} catch (ValidationException ve) {
			System.out.println("Validation failed for event " + incomingEvent.getId() + ": " + ve.getMessage());
			sendToDeadLetter(incomingEvent);
			eventQueue.acknowledge(deliveryTag);

		} catch (Exception e) {
			System.out.println("Unexpected failure for event " + incomingEvent.getId() + ": " + e.getMessage());
			sendToDeadLetter(incomingEvent);
			eventQueue.acknowledge(deliveryTag);
		}
	}

	private void validateEvent(Event event) throws ValidationException {

		List<Event> existingEvents = repository.findByUUID(event.getId());
		if (existingEvents == null || existingEvents.isEmpty()) return;

		for (Event existing : existingEvents) {

			if (!isValidActionSequence(existing.getAction(), event.getAction())) {
				throw new ValidationException("Invalid action order: " + event.getAction() + " after " + existing.getAction());
			}

		}
	}

	private boolean isValidActionSequence(EventAction previous, EventAction incoming) {
		if (previous == null) return true;
		return incoming.getActionOrder() >= previous.getActionOrder();
	}

	private void persistEvent(Event event) throws EventRepositoryErrorException, InterruptedException {
		int attemptCount = 0;
		while (true) {
			try {
				repository.persist(event);
				return;
			} catch (EventRepositoryErrorException e) {
				attemptCount++;
				if (attemptCount >= MAX_RETRIES) {
					throw e;
				}
				System.out.println("Persist attempt " + attemptCount + " failed for event " + event.getId() + ". Retrying...");
				TimeUnit.MILLISECONDS.sleep(RETRY_DELAY_MS);
			}
		}
	}

	private void forwardEvent(Event event) {
		eventQueue.push("statistics", event);
		eventQueue.push("subscription", event);
	}

	private void sendToDeadLetter(Event event) {
		try {
			eventQueue.push("dead-letter-queue", event);
		} catch (Exception e) {
			System.out.println("Failed to push to dead-letter-queue for event " + event.getId() + ":: " + e.getMessage());
		}
	}
}


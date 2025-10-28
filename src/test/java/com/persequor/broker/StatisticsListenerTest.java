package com.persequor.broker;

import com.persequor.model.Event;
import com.persequor.model.EventAction;
import com.persequor.repository.StatisticsRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.*;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class StatisticsListenerTest {

	@Mock
	private EventQueue eventQueue;

	@Mock
	private StatisticsRepository statisticsRepository;

	@InjectMocks
	private StatisticsListener statisticsListener;

	@BeforeEach
	void setUp() {
		MockitoAnnotations.openMocks(this);
		statisticsListener = new StatisticsListener(eventQueue, statisticsRepository);
	}

	private Event createEvent(UUID id) {
		Event event = new Event();
		event.setId(id);
		event.setSource("persequorData");
		event.setEventTime(LocalDateTime.now());
		event.setRecordTime(LocalDateTime.now());
		event.setAction(EventAction.CREATE);
		event.setTrackedItemIds(List.of("P1", "P2", "P"));
		return event;
	}

	@Test
	void executeEvent() {
		for (int i = 0; i < 10; i++) {
			Event event = createEvent(UUID.randomUUID());
			statisticsListener.handle(event, i);
		}
		verify(statisticsRepository, atLeastOnce()).updateStatistics(any(LocalDate.class), anyInt());
		for (int i = 0; i < 10; i++) {
			verify(eventQueue).acknowledge(i);
		}
	}

	@Test
	void testEvents() {
		Event today = createEvent(UUID.randomUUID());
		today.setEventTime(LocalDateTime.now());

		Event yesterday = createEvent(UUID.randomUUID());
		yesterday.setEventTime(LocalDateTime.now().minusDays(1));

		for (int i = 0; i < 5; i++) statisticsListener.handle(today, i);
		for (int i = 5; i < 10; i++) statisticsListener.handle(yesterday, i);

		verify(statisticsRepository).updateStatistics(eq(LocalDate.now()), eq(15));
		verify(statisticsRepository).updateStatistics(eq(LocalDate.now().minusDays(1)), eq(15));

		for (int i = 0; i < 10; i++)
			verify(eventQueue).acknowledge(i);
	}


}

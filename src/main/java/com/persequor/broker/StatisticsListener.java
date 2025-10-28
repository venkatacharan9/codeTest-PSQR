package com.persequor.broker;

import com.persequor.model.BatchEvent;
import com.persequor.model.Event;
import com.persequor.repository.StatisticsRepository;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class StatisticsListener implements EventListener {

    private final EventQueue eventQueue;
    private final StatisticsRepository statisticsRepository;

    private final List<BatchEvent> batch = new ArrayList<>();

    private static final int BATCH_SIZE = 10;
    private static final int MAX_RETRIES = 3;

    public StatisticsListener(EventQueue eventQueue, StatisticsRepository statisticsRepository) {
        this.eventQueue = eventQueue;
        this.statisticsRepository = statisticsRepository;
        scheduleMidnight();
    }

    @Override
    public synchronized void handle(Event event, int deliveryTag) {
        if (!validatingFields(event)) {
            System.out.println("Invalid event: " + (event != null ? event.getId() : "null"));
            eventQueue.acknowledge(deliveryTag);
            return;
        }
        batch.add(new BatchEvent(event, deliveryTag));
        System.out.println("Adding event to batch :"+event.getId());

        if (batch.size() >= BATCH_SIZE) {
            executeBatch();
        }
    }

    private void executeBatch() {
        if (batch.isEmpty()) return;

        List<BatchEvent> currentBatch = new ArrayList<>(batch);
        batch.clear();

        Map<LocalDate, Integer> dailyTotals = new HashMap<>();

        for (BatchEvent batchEvent : currentBatch) {
            Event event = batchEvent.getEvent();
            LocalDate eventDay = event.getEventTime().toLocalDate();
            int trackedCount = event.getTrackedItemIds().size();
            dailyTotals.merge(eventDay, trackedCount, Integer::sum);
        }

        for (Map.Entry<LocalDate, Integer> entry : dailyTotals.entrySet()) {
            LocalDate day = entry.getKey();
            int totalTracked = entry.getValue();

            System.out.println("Total trackedItems = "+totalTracked+" on - "+day);

            boolean success = false;
            int attempt = 0;
            while (!success && attempt < MAX_RETRIES) {
                try {
                    statisticsRepository.updateStatistics(day, totalTracked);
                    success = true;
                } catch (Exception ex) {
                    attempt++;
                    System.out.println("Failed to update for " + day +
                            " (attempt " + attempt + "): " + ex.getMessage());
                    if (attempt < MAX_RETRIES) {
                        try {
                            Thread.sleep(200L * attempt);
                        } catch (InterruptedException ignored) {
                        }
                    }
                }
            }

            if (!success) {
                System.out.println("Could not update for day " + day +
                        " after " + MAX_RETRIES + " retries.");
            }
        }

        for (BatchEvent batchEvent : currentBatch) {
            eventQueue.acknowledge(batchEvent.getDeliveryTag());
        }
    }


    private boolean validatingFields(Event event) {
        if (event == null) return false;
        if (event.getEventTime() == null) return false;
        if (event.getTrackedItemIds() == null || event.getTrackedItemIds().isEmpty()) return false;
        if (event.getId() == null) return false;
        return event.getSource() != null && !event.getSource().isBlank();
    }


    public synchronized void flush() {
        if (!batch.isEmpty()) {
            executeBatch();
        }
    }

    //Automatically runs every day at night, To process the leftover events in batch.
    public void scheduleMidnight() {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

        Runnable flushTask = this::flush;

        long initialDelay = Duration.between(LocalDateTime.now(), nextMidnight()).toMillis();
        long oneDay = TimeUnit.DAYS.toMillis(1);

        scheduler.scheduleAtFixedRate(flushTask, initialDelay, oneDay, TimeUnit.MILLISECONDS);
    }

    private LocalDateTime nextMidnight() {
        return LocalDate.now().plusDays(1).atStartOfDay();
    }

}

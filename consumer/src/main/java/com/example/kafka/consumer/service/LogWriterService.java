package com.example.kafka.consumer.service;

import com.example.kafka.consumer.entity.LogEntity;
import com.example.kafka.consumer.model.LogEntry;
import com.example.kafka.consumer.repository.LogRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Writes log entries to file and database.
 */
@Service
public class LogWriterService {

    private static final Logger log = LoggerFactory.getLogger(LogWriterService.class);
    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ISO_INSTANT;
    private final ReentrantLock fileLock = new ReentrantLock();

    private final LogRepository logRepository;
    private final Path logFilePath;

    public LogWriterService(LogRepository logRepository,
                            @Value("${log.file.path:logs/aggregated.log}") String logFilePath) {
        this.logRepository = logRepository;
        this.logFilePath = Path.of(logFilePath);
    }

    public void write(LogEntry entry) {
        writeToFile(entry);
        writeToDb(entry);
    }

    private void writeToFile(LogEntry entry) {
        fileLock.lock();
        try {
            Files.createDirectories(logFilePath.getParent());
            String message = entry.message() != null ? entry.message() : "";
            String line = String.format("[%s] %s %s: %s%n",
                    FORMATTER.format(entry.timestamp()),
                    entry.serviceName(),
                    entry.level(),
                    message);
            Files.writeString(logFilePath, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            log.debug("Written log to file: {} {}", entry.serviceName(), entry.level());
        } catch (IOException e) {
            log.error("Failed to write log to file: {}", e.getMessage());
        } finally {
            fileLock.unlock();
        }
    }

    private void writeToDb(LogEntry entry) {
        try {
            String message = entry.message() != null ? entry.message() : "";
            LogEntity entity = new LogEntity(
                    entry.serviceName(),
                    entry.level(),
                    message,
                    entry.timestamp()
            );
            logRepository.save(entity);
            log.debug("Written log to DB: {} {}", entry.serviceName(), entry.level());
        } catch (Exception e) {
            log.error("Failed to write log to DB: {}", e.getMessage());
        }
    }
}

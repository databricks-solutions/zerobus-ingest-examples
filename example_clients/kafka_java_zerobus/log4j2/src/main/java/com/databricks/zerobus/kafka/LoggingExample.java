package com.databricks.zerobus.kafka;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/** Logs a few events; the Kafka appender in log4j2.xml ships them to a Zerobus table. */
public class LoggingExample {

    private static final Logger LOG = LogManager.getLogger(LoggingExample.class);

    public static void main(String[] args) {
        LOG.info("application started");
        LOG.warn("disk usage at {}%", 91);
        try {
            Integer.parseInt("not-a-number");
        } catch (NumberFormatException e) {
            LOG.error("failed to parse input", e);
        }
        // Shuts down Log4j, which flushes and closes the Kafka appender.
        LogManager.shutdown();
    }
}

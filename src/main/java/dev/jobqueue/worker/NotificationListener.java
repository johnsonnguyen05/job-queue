package dev.jobqueue.worker;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Holds one dedicated (unpooled) connection that LISTENs on {@code job_enqueued} and wakes
 * the worker loop when a notification arrives. If the connection drops, the worker still
 * finds jobs by polling, and this listener reconnects.
 */
@Component
@ConditionalOnProperty(name = "queue.worker-enabled", havingValue = "true", matchIfMissing = true)
public class NotificationListener implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final WakeSignal wake;
    private final String url;
    private final String user;
    private final String password;
    private volatile boolean running;
    private Thread thread;

    public NotificationListener(WakeSignal wake,
                                @Value("${spring.datasource.url}") String url,
                                @Value("${spring.datasource.username}") String user,
                                @Value("${spring.datasource.password}") String password) {
        this.wake = wake;
        this.url = url;
        this.user = user;
        this.password = password;
    }

    @Override
    public void start() {
        running = true;
        thread = Thread.ofPlatform().name("pg-listen").daemon().start(this::run);
    }

    private void run() {
        while (running) {
            try (Connection conn = DriverManager.getConnection(url, user, password);
                 Statement st = conn.createStatement()) {
                st.execute("LISTEN job_enqueued");
                PGConnection pg = conn.unwrap(PGConnection.class);
                log.info("listening for job_enqueued notifications");
                while (running) {
                    PGNotification[] notes = pg.getNotifications(1000);
                    if (notes != null && notes.length > 0) wake.signal();
                }
            } catch (Exception e) {
                if (!running) return;
                log.warn("notification listener error, reconnecting in 1s: {}", e.toString());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) thread.interrupt();
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}

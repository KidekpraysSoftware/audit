package org.kidekdev.springaudit.demo.support;

import jakarta.persistence.EntityManagerFactory;
import org.kidekdev.springaudit.config.AuditPersistenceConfiguration;
import org.kidekdev.springaudit.demo.AuditDatabaseConfiguration;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

public final class TestSchema implements AutoCloseable {
    public static final String JDBC = "jdbc:postgresql://127.0.0.1:"
            + System.getenv().getOrDefault("AUDIT_POSTGRES_PORT", "35432") + "/audit";

    private final String name = "audit_it_" + UUID.randomUUID().toString().replace("-", "");
    private final DataSource dataSource = new DriverManagerDataSource(JDBC, "audit", "audit-local");
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();

    public TestSchema() {
        jdbc.execute("create schema " + name);
        try {
            TestPropertyValues.of("audit.enabled=true", "spring.jpa.properties.hibernate.default_schema=" + name,
                    "spring.jpa.hibernate.ddl-auto=update").applyTo(context);
            context.registerBean(DataSource.class, () -> dataSource);
            context.register(AuditDatabaseConfiguration.class, AuditPersistenceConfiguration.class);
            context.refresh();
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    public long count() {
        return Objects.requireNonNull(jdbc.queryForObject("select count(*) from " + name + ".audit_event", Long.class));
    }

    public Map<UUID, String> bodies() {
        var bodies = new HashMap<UUID, String>();
        jdbc.query("select id, body from " + name + ".audit_event", row -> {
            bodies.put(row.getObject("id", UUID.class), row.getString("body"));
        });
        return bodies;
    }

    public AuditRepository repository() {
        return context.getBean(AuditRepository.class);
    }

    public EntityManagerFactory entityManagerFactory() {
        return context.getBean(EntityManagerFactory.class);
    }

    public boolean isBlockingAnotherConnection(int backendPid) {
        return Objects.requireNonNull(jdbc.queryForObject("""
                select exists (
                    select 1 from pg_stat_activity where ? = any(pg_blocking_pids(pid))
                )
                """, Boolean.class, backendPid));
    }

    public String name() {
        return name;
    }

    @Override
    public void close() {
        try {
            context.close();
        } finally {
            jdbc.execute("drop schema " + name + " cascade");
        }
    }
}

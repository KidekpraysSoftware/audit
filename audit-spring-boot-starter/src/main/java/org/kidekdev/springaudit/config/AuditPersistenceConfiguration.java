package org.kidekdev.springaudit.config;

import jakarta.persistence.EntityManagerFactory;
import org.hibernate.cfg.AvailableSettings;
import org.kidekdev.springaudit.persistence.AuditEntityMapper;
import org.kidekdev.springaudit.persistence.AuditEntityMapperImpl;
import org.kidekdev.springaudit.persistence.AuditEventEntity;
import org.kidekdev.springaudit.persistence.AuditEventJpaRepository;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.kidekdev.springaudit.persistence.AuditRepositoryImpl;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.jpa.repository.support.JpaRepositoryFactory;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.SharedEntityManagerCreator;
import org.springframework.orm.jpa.persistenceunit.PersistenceManagedTypes;
import org.springframework.orm.jpa.vendor.HibernateJpaVendorAdapter;

import java.util.Map;
import javax.sql.DataSource;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "db", matchIfMissing = true)
public class AuditPersistenceConfiguration {
    @Bean(defaultCandidate = false)
    LocalContainerEntityManagerFactoryBean auditEntityManagerFactory(DataSource dataSource, AuditProperties settings) {
        settings.validateDatabase();
        var factory = new LocalContainerEntityManagerFactoryBean();
        factory.setDataSource(dataSource);
        factory.setPersistenceUnitName("audit");
        factory.setManagedTypes(PersistenceManagedTypes.of(AuditEventEntity.class.getName()));
        factory.setJpaVendorAdapter(new HibernateJpaVendorAdapter());
        factory.setJpaPropertyMap(Map.of(
                AvailableSettings.DEFAULT_SCHEMA, settings.getDatabaseSchema(),
                AvailableSettings.HBM2DDL_AUTO, settings.getSchemaAction(),
                AvailableSettings.STATEMENT_BATCH_SIZE, settings.getJdbcBatchSize(),
                AvailableSettings.ORDER_INSERTS, true,
                AvailableSettings.ORDER_UPDATES, true
        ));
        return factory;
    }

    @Bean(defaultCandidate = false)
    JpaTransactionManager auditTransactionManager(
            @Qualifier("auditEntityManagerFactory") EntityManagerFactory factory) {
        return new JpaTransactionManager(factory);
    }

    @Bean(defaultCandidate = false)
    AuditEventJpaRepository auditEventJpaRepository(
            @Qualifier("auditEntityManagerFactory") EntityManagerFactory factory) {
        // Bind this repository to the audit unit independently of the application's JPA configuration.
        var entityManager = SharedEntityManagerCreator.createSharedEntityManager(factory);
        return new JpaRepositoryFactory(entityManager).getRepository(AuditEventJpaRepository.class);
    }

    @Bean
    AuditEntityMapper auditEntityMapper() {
        return new AuditEntityMapperImpl();
    }

    @Bean
    AuditRepository auditRepository(
            @Qualifier("auditEventJpaRepository") AuditEventJpaRepository events,
            @Qualifier("auditTransactionManager") JpaTransactionManager transactions,
            AuditEntityMapper mapper) {
        return new AuditRepositoryImpl(events, transactions, mapper);
    }
}

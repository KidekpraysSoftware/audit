package org.kidekdev.springaudit.ingress;

import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.scheduling.support.PeriodicTrigger;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;

public final class SpringAuditIngress<T> {
    private final QueueChannel channel;
    private final Class<T> payloadType;

    public SpringAuditIngress(QueueChannel channel, Class<T> payloadType) {
        this.channel = channel;
        this.payloadType = payloadType;
    }

    public PollingConsumer consumer(Consumer<T> dispatch, Duration pollInterval) {
        var endpoint = new PollingConsumer(channel, message -> dispatch.accept(payload(message)));
        endpoint.setTrigger(new PeriodicTrigger(pollInterval));
        endpoint.setMaxMessagesPerPoll(64);
        endpoint.setReceiveTimeout(0);
        return endpoint;
    }

    public boolean offer(T event) {
        return channel.send(new GenericMessage<>(event), 0);
    }

    public int size() {
        return channel.getQueueSize();
    }

    public List<T> drain() {
        return channel.clear().stream().map(this::payload).toList();
    }

    public void clear() {
        channel.clear();
    }

    private T payload(Message<?> message) {
        return payloadType.cast(message.getPayload());
    }
}

package com.mall.common.trace;

import feign.Client;
import feign.micrometer.FeignContext;
import feign.micrometer.MicrometerObservationCapability;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
@ConditionalOnProperty(name = "spring.cloud.openfeign.micrometer.enabled", havingValue = "true", matchIfMissing = true)
public final class InternalFeignObservationCapability extends MicrometerObservationCapability {
    private static final InternalFeignObservationConvention CONVENTION = new InternalFeignObservationConvention();
    private final ObservationRegistry observations;

    public InternalFeignObservationCapability(ObservationRegistry observations) {
        super(observations, CONVENTION);
        this.observations = observations;
    }

    @Override
    public Client enrich(Client client) {
        return (request, options) -> {
            FeignContext context;
            Observation observation;
            try {
                context = new FeignContext(request);
                observation = Observation.start(CONVENTION, () -> context, observations);
            } catch (RuntimeException unavailable) {
                return client.execute(request, options);
            }
            try {
                var response = client.execute(request, options);
                context.setResponse(response);
                return response;
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    observation.error(failure);
                } catch (RuntimeException ignored) {
                }
                throw failure;
            } finally {
                try {
                    observation.stop();
                } catch (RuntimeException ignored) {
                }
            }
        };
    }
}

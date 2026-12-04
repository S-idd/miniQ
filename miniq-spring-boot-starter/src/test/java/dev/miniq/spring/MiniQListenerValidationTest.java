package dev.miniq.spring;

import dev.miniq.client.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MiniQListenerValidationTest {
    private static ApplicationContextRunner runner(int port) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .withPropertyValues("miniq.host=127.0.0.1", "miniq.port=" + port);
    }

    static class NoParameter { @MiniQListener(topic = "t") void handle() { } }
    static class TwoParameters { @MiniQListener(topic = "t") void handle(String a, String b) { } }
    static class WrongType { @MiniQListener(topic = "t") void handle(Integer payload) { } }
    static class StaticMethod { @MiniQListener(topic = "t") static void handle(String payload) { } }
    static class PrivateMethod { @MiniQListener(topic = "t") private void handle(String payload) { } }
    static class BlankTopic { @MiniQListener(topic = "  ") void handle(String payload) { } }
    static class InvalidTopic { @MiniQListener(topic = "bad topic!") void handle(String payload) { } }
    static class AckTooSmall { @MiniQListener(topic = "t", ackTimeoutMs = 99) void handle(String payload) { } }
    static class AckTooLarge { @MiniQListener(topic = "t", ackTimeoutMs = 300_001) void handle(String payload) { } }
    static class AckZero { @MiniQListener(topic = "t", ackTimeoutMs = 0) void handle(String payload) { } }

    static Stream<Arguments> invalidListeners() {
        return Stream.of(
                Arguments.of(NoParameter.class, "exactly one parameter"),
                Arguments.of(TwoParameters.class, "exactly one parameter"),
                Arguments.of(WrongType.class, "java.lang.Integer"),
                Arguments.of(StaticMethod.class, "must not be static"),
                Arguments.of(PrivateMethod.class, "must not be private"),
                Arguments.of(BlankTopic.class, "topic must not be blank"),
                Arguments.of(InvalidTopic.class, "'bad topic!'"),
                Arguments.of(AckTooSmall.class, "but is 99"),
                Arguments.of(AckTooLarge.class, "but is 300001"),
                Arguments.of(AckZero.class, "but is 0"));
    }

    @ParameterizedTest
    @MethodSource("invalidListeners")
    void invalidListenerFailsStartupNamingBeanAndMethod(Class<?> type, String reason) throws Exception {
        String beanName = "bad" + type.getSimpleName();
        runner(BrokerFixture.unusedPort()).withBean(beanName, type).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).rootCause()
                    .hasMessageContaining("bean '" + beanName + "'")
                    .hasMessageContaining(type.getSimpleName() + ".handle")
                    .hasMessageContaining(reason);
        });
        assertThat(ListenerTestSupport.listenerThreads()).isEmpty();
    }

    static class BoundaryAckTimeouts {
        @MiniQListener(topic = "low", ackTimeoutMs = 100) void low(String payload) { }
        @MiniQListener(topic = "high", ackTimeoutMs = 300_000) void high(Message message) { }
        @MiniQListener(topic = "default") void serverDefault(String payload) { }
    }

    @Test
    void boundaryAckTimeoutsAreAcceptedAndPassedThrough() throws Exception {
        runner(BrokerFixture.unusedPort()).withBean("boundary", BoundaryAckTimeouts.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers())
                    .extracting(c -> c.topic() + "=" + c.ackTimeoutMs())
                    .containsExactlyInAnyOrder("low=OptionalLong[100]", "high=OptionalLong[300000]",
                            "default=OptionalLong.empty");
        });
    }

    static class PlainBean {
        final List<String> calls = new CopyOnWriteArrayList<>();
        @MiniQListener(topic = "plain") void handle(String payload) { calls.add(payload); }
    }

    @Test
    void disabledRegistersNothingAndAnnotatedBeansStayPlainBeans() throws Exception {
        runner(BrokerFixture.unusedPort()).withPropertyValues("miniq.enabled=false")
                .withBean("plain", PlainBean.class).run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(MiniQListenerAnnotationBeanPostProcessor.class);
                    assertThat(context.getBeansOfType(MiniQListenerContainer.class)).isEmpty();
                    PlainBean bean = context.getBean(PlainBean.class);
                    assertThat(bean.getClass()).isEqualTo(PlainBean.class);
                    bean.handle("direct call");
                    assertThat(bean.calls).containsExactly("direct call");
                });
        assertThat(ListenerTestSupport.listenerThreads()).isEmpty();
    }

    @Test
    void invalidReconnectInitialFailsStartupNamingTheProperty() {
        new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .withPropertyValues("miniq.listener.reconnect-initial-ms=0").run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("miniq.listener.reconnect-initial-ms");
                });
    }

    @Test
    void reconnectMaxBelowInitialFailsStartupNamingTheProperty() {
        new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .withPropertyValues("miniq.listener.reconnect-initial-ms=100", "miniq.listener.reconnect-max-ms=99")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("miniq.listener.reconnect-max-ms");
                });
    }

    @Test
    void listenerPropertiesDefaultTo500And30000() {
        new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .run(context -> {
                    MiniQProperties.Listener listener = context.getBean(MiniQProperties.class).getListener();
                    assertThat(listener.getReconnectInitialMs()).isEqualTo(500);
                    assertThat(listener.getReconnectMaxMs()).isEqualTo(30_000);
                });
    }

    static class PrototypeListener { @MiniQListener(topic = "proto") void handle(String payload) { } }

    @Test
    void prototypeListenerBeanIsRejectedNamingBeanAndMethod() throws Exception {
        runner(BrokerFixture.unusedPort())
                .withBean("protoListener", PrototypeListener.class, PrototypeListener::new,
                        definition -> definition.setScope("prototype"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThatThrownBy(() -> context.getBean("protoListener")).rootCause()
                            .hasMessageContaining("bean 'protoListener'")
                            .hasMessageContaining("PrototypeListener.handle")
                            .hasMessageContaining("must be on a singleton bean but the bean's scope is 'prototype'");
                    assertThat(context.getBeansOfType(MiniQListenerContainer.class)).as("no container registered").isEmpty();
                });
        assertThat(ListenerTestSupport.listenerThreads()).isEmpty();
    }

    @Test
    void invalidLazyListenerFailsAtFirstFetchNotAtStartup() throws Exception {
        runner(BrokerFixture.unusedPort())
                .withBean("lazyBad", TwoParameters.class, TwoParameters::new, definition -> definition.setLazyInit(true))
                .run(context -> {
                    assertThat(context).as("a lazy bean is not validated at startup").hasNotFailed();
                    assertThatThrownBy(() -> context.getBean("lazyBad")).rootCause()
                            .hasMessageContaining("bean 'lazyBad'")
                            .hasMessageContaining("TwoParameters.handle")
                            .hasMessageContaining("exactly one parameter");
                    assertThat(context.getBeansOfType(MiniQListenerContainer.class)).as("no container registered").isEmpty();
                });
        assertThat(ListenerTestSupport.listenerThreads()).isEmpty();
    }

    static class ValidListener { @MiniQListener(topic = "valid") void handle(String payload) { } }

    @Test
    void aValidAndAnInvalidListenerTogetherFailStartupAndNoSupervisorEverStarts() throws Exception {
        int before = MiniQListenerContainer.supervisorsCreated();
        runner(BrokerFixture.unusedPort())
                .withBean("aaaValidListener", ValidListener.class)
                .withBean("zzzBadListener", TwoParameters.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .hasMessageContaining("bean 'zzzBadListener'")
                            .hasMessageContaining("TwoParameters.handle")
                            .hasMessageContaining("exactly one parameter");
                });
        // Containers start only after every singleton exists, so a failed startup never had a live
        // non-daemon supervisor that could keep the JVM alive.
        assertThat(MiniQListenerContainer.supervisorsCreated()).as("no supervisor started by a failed startup")
                .isEqualTo(before);
        assertThat(ListenerTestSupport.listenerThreads()).isEmpty();
    }

    static class RetryingListener { @MiniQListener(topic = "retry") void handle(String payload) { } }

    @Test
    void containersUseTheListenerReconnectProperties() throws Exception {
        runner(BrokerFixture.unusedPort())
                .withPropertyValues("miniq.listener.reconnect-initial-ms=1", "miniq.listener.reconnect-max-ms=5")
                .withBean("retrying", RetryingListener.class).run(context -> {
                    MiniQListenerContainer container = context.getBean(MiniQListenerAnnotationBeanPostProcessor.class)
                            .containers().getFirst();
                    Await.until("20 connect attempts with a 5 ms cap", () -> container.connectAttempts.get() >= 20);
                    // Snapshot first: the supervisor keeps appending, and a live subList view would throw CME.
                    assertThat(List.copyOf(container.backoffDelays).subList(0, 5)).containsExactly(1L, 2L, 4L, 5L, 5L);
                });
    }
}

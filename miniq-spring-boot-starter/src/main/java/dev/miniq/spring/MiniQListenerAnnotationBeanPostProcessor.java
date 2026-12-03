package dev.miniq.spring;

import dev.miniq.client.Message;
import dev.miniq.client.MessageHandler;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.aop.framework.AopInfrastructureBean;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.BeanInitializationException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Finds {@link MiniQListener} methods on every bean and registers one {@link MiniQListenerContainer}
 * per method as a singleton, so the context's lifecycle processor starts and stops it.
 *
 * <p>A {@code BeanPostProcessor} sees each bean after initialization, including the final proxy, so an
 * invalid method fails that bean's creation and the startup error names the bean. Methods are found on
 * {@link AopUtils#getTargetClass} and invoked through {@link AopUtils#selectInvocableMethod}, so
 * proxied beans work.
 *
 * <p>The processor follows the context lifecycle itself: it is running between the context's start and
 * stop. A container registered while the context starts is started by the context's lifecycle processor.
 * A container registered while the processor is running (a {@code @Lazy} bean fetched later) is started
 * here as soon as it is registered, because the lifecycle processor has already collected its beans. A
 * container registered while the context is stopped stays stopped until the context starts again. Once
 * {@link #destroy()} has begun, a container is never registered or started: the check, the registration
 * and the start happen under one monitor that {@code destroy()} also takes, so there is no window between
 * them. A listener on a non-singleton bean (prototype or another scope) fails with a message naming the
 * bean and the method: every instance would open its own connection that nothing owns or closes.
 */
public class MiniQListenerAnnotationBeanPostProcessor
        implements BeanPostProcessor, BeanFactoryAware, SmartLifecycle, DisposableBean {
    private static final Log LOG = LogFactory.getLog(MiniQListenerAnnotationBeanPostProcessor.class);
    /** Same rule as the client and the protocol. */
    private static final Pattern TOPIC = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final long MIN_ACK_TIMEOUT_MS = 100;
    private static final long MAX_ACK_TIMEOUT_MS = 300_000;

    private final ObjectProvider<MiniQProperties> properties;
    private final Set<Class<?>> nonAnnotatedClasses = ConcurrentHashMap.newKeySet();
    private final List<MiniQListenerContainer> containers = new CopyOnWriteArrayList<>();
    private final AtomicInteger containerIds = new AtomicInteger();
    private ConfigurableListableBeanFactory beanFactory;
    /** Guards running, destroyed, and the check-add-start of a container in register(). */
    private final Object lifecycleMonitor = new Object();
    // Guarded by lifecycleMonitor.
    private boolean running;
    private boolean destroyed;
    /** Test hook only: runs in register() right after the destroyed check, still under the monitor. */
    volatile Runnable afterDestroyedCheck = () -> { };

    public MiniQListenerAnnotationBeanPostProcessor(ObjectProvider<MiniQProperties> properties) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public void setBeanFactory(BeanFactory beanFactory) {
        if (!(beanFactory instanceof ConfigurableListableBeanFactory configurable)) {
            throw new IllegalStateException("@MiniQListener requires a ConfigurableListableBeanFactory");
        }
        this.beanFactory = configurable;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (bean instanceof AopInfrastructureBean || bean instanceof MiniQListenerContainer) return bean;
        Class<?> targetClass = AopUtils.getTargetClass(bean);
        if (nonAnnotatedClasses.contains(targetClass)) return bean;
        Map<Method, MiniQListener> annotated = MethodIntrospector.selectMethods(targetClass,
                (MethodIntrospector.MetadataLookup<MiniQListener>) method ->
                        AnnotationUtils.findAnnotation(method, MiniQListener.class));
        if (annotated.isEmpty()) {
            nonAnnotatedClasses.add(targetClass);
            return bean;
        }
        List<Map.Entry<Method, MiniQListener>> ordered = annotated.entrySet().stream()
                .sorted(Comparator.comparing(entry -> entry.getKey().toGenericString())).toList();
        for (Map.Entry<Method, MiniQListener> entry : ordered) {
            register(bean, beanName, entry.getKey(), entry.getValue());
        }
        return bean;
    }

    private void register(Object bean, String beanName, Method method, MiniQListener listener) {
        String where = "@MiniQListener method '" + method.getDeclaringClass().getSimpleName() + "."
                + method.getName() + "' on bean '" + beanName + "'";
        if (beanFactory.containsBeanDefinition(beanName)) {
            BeanDefinition definition = beanFactory.getMergedBeanDefinition(beanName);
            if (!definition.isSingleton()) {
                throw invalid(where, "must be on a singleton bean but the bean's scope is '"
                        + definition.getScope() + "'");
            }
        }
        int modifiers = method.getModifiers();
        if (Modifier.isStatic(modifiers)) throw invalid(where, "must not be static");
        if (Modifier.isPrivate(modifiers)) throw invalid(where, "must not be private");
        if (method.getParameterCount() != 1) {
            throw invalid(where, "must have exactly one parameter of type String or " + Message.class.getName()
                    + " but has " + method.getParameterCount());
        }
        Class<?> parameter = method.getParameterTypes()[0];
        boolean wantsMessage = parameter == Message.class;
        if (!wantsMessage && parameter != String.class) {
            throw invalid(where, "parameter must be String or " + Message.class.getName()
                    + " but is " + parameter.getName());
        }
        String topic = listener.topic();
        if (topic == null || topic.isBlank()) throw invalid(where, "topic must not be blank");
        if (!TOPIC.matcher(topic).matches()) {
            throw invalid(where, "topic '" + topic + "' must match " + TOPIC.pattern());
        }
        long ackTimeout = listener.ackTimeoutMs();
        if (ackTimeout != MiniQListener.SERVER_DEFAULT_ACK_TIMEOUT
                && (ackTimeout < MIN_ACK_TIMEOUT_MS || ackTimeout > MAX_ACK_TIMEOUT_MS)) {
            throw invalid(where, "ackTimeoutMs must be -1 (server default) or between "
                    + MIN_ACK_TIMEOUT_MS + " and " + MAX_ACK_TIMEOUT_MS + " but is " + ackTimeout);
        }
        Method invocable;
        try {
            invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
        } catch (IllegalStateException notOnProxy) {
            throw invalid(where, "cannot be invoked on the proxy: " + notOnProxy.getMessage());
        }
        ReflectionUtils.makeAccessible(invocable);

        MiniQProperties settings = properties.getObject();
        String name = beanName + "." + method.getName();
        MiniQListenerContainer container = new MiniQListenerContainer(name, topic,
                ackTimeout == MiniQListener.SERVER_DEFAULT_ACK_TIMEOUT ? OptionalLong.empty() : OptionalLong.of(ackTimeout),
                handler(bean, invocable, wantsMessage), MiniQListenerContainer.clientFactory(settings),
                settings.getListener().getReconnectInitialMs(), settings.getListener().getReconnectMaxMs());
        // A bean whose creation began before the context closed can finish after destroy() ran (Spring
        // destroys disposable beans first and only then waits for in-progress creations), so the check,
        // the add and the start share one monitor with destroy(): either destroy() sees this container and
        // stops it, or this method sees destroyed and never starts it. start() only creates a thread and
        // takes the container lock briefly, and destroy() calls stop() outside the monitor, so holding the
        // monitor here cannot block or deadlock.
        synchronized (lifecycleMonitor) {
            if (destroyed) {
                LOG.warn(where + " was not started: the application context is closing or closed");
                return;
            }
            afterDestroyedCheck.run();
            containers.add(container);
            // The lifecycle processor only starts containers that exist when the context starts.
            if (running) container.start();
        }
        beanFactory.registerSingleton(MiniQListenerContainer.class.getName() + "#" + containerIds.getAndIncrement(),
                container);
    }

    /** The context started (or started again); a container registered from now on starts on registration. */
    @Override
    public void start() {
        synchronized (lifecycleMonitor) {
            if (!destroyed) running = true;
        }
    }

    /** The context stopped; a container registered from now on stays stopped until the next start. */
    @Override
    public void stop() {
        synchronized (lifecycleMonitor) {
            running = false;
        }
    }

    @Override
    public boolean isRunning() {
        synchronized (lifecycleMonitor) {
            return running;
        }
    }

    /**
     * Lowest phase: running before any other lifecycle bean starts (one of them may fetch a lazy listener
     * bean) and after every container has stopped.
     */
    @Override
    public int getPhase() {
        return Integer.MIN_VALUE;
    }

    /**
     * Not pauseable, like the containers: listeners keep running across {@code pause()}, so a {@code @Lazy}
     * listener bean fetched while the context is paused starts at once, the same as its running peers.
     */
    @Override
    public boolean isPauseable() {
        return false;
    }

    /** Invokes the method; an exception propagates to the client so the message is not acked. */
    private static MessageHandler handler(Object bean, Method invocable, boolean wantsMessage) {
        return message -> {
            try {
                invocable.invoke(bean, wantsMessage ? message : message.payload());
            } catch (InvocationTargetException failed) {
                Throwable cause = failed.getCause();
                if (cause instanceof Exception exception) throw exception;
                if (cause instanceof Error error) throw error;
                throw failed;
            }
        };
    }

    private static BeanInitializationException invalid(String where, String reason) {
        return new BeanInitializationException(where + " " + reason);
    }

    /** Containers registered so far; package-private for tests. */
    List<MiniQListenerContainer> containers() {
        return List.copyOf(containers);
    }

    /**
     * Stops every container, also when the context fails to refresh and lifecycle stop never runs. After the
     * flag is set no container is registered or started, so the snapshot holds every container that ever
     * could run. Each stop() is bounded and idempotent, and runs outside the monitor.
     */
    @Override
    public void destroy() {
        List<MiniQListenerContainer> registered;
        synchronized (lifecycleMonitor) {
            destroyed = true;
            running = false;
            registered = List.copyOf(containers);
        }
        for (MiniQListenerContainer container : registered) container.stop();
    }
}

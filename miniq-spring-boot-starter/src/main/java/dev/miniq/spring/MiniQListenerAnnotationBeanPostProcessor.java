package dev.miniq.spring;

import dev.miniq.client.Message;
import dev.miniq.client.MessageHandler;
import org.springframework.aop.framework.AopInfrastructureBean;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.BeanInitializationException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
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
 * <p>A container registered while the context starts is started by the context's lifecycle processor. A
 * container registered after all singletons were instantiated (a {@code @Lazy} bean fetched later) is
 * started here as soon as it is registered, because the lifecycle processor has already collected its
 * beans. A listener on a non-singleton bean (prototype or another scope) fails with a message naming the
 * bean and the method: every instance would open its own connection that nothing owns or closes.
 */
public class MiniQListenerAnnotationBeanPostProcessor
        implements BeanPostProcessor, BeanFactoryAware, SmartInitializingSingleton, DisposableBean {
    /** Same rule as the client and the protocol. */
    private static final Pattern TOPIC = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final long MIN_ACK_TIMEOUT_MS = 100;
    private static final long MAX_ACK_TIMEOUT_MS = 300_000;

    private final ObjectProvider<MiniQProperties> properties;
    private final Set<Class<?>> nonAnnotatedClasses = ConcurrentHashMap.newKeySet();
    private final List<MiniQListenerContainer> containers = new CopyOnWriteArrayList<>();
    private final AtomicInteger containerIds = new AtomicInteger();
    private ConfigurableListableBeanFactory beanFactory;
    /** True once every singleton exists; later containers are started on registration. */
    private volatile boolean singletonsInstantiated;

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
        containers.add(container);
        beanFactory.registerSingleton(MiniQListenerContainer.class.getName() + "#" + containerIds.getAndIncrement(),
                container);
        // The lifecycle processor only starts containers that exist when the context starts. No bean can be
        // created after destroy() (the factory refuses it), and a container created during close is stopped
        // by destroy() because it is already in the list.
        if (singletonsInstantiated) container.start();
    }

    /** Every singleton exists now; a container registered after this point is started on registration. */
    @Override
    public void afterSingletonsInstantiated() {
        singletonsInstantiated = true;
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

    /** Stops every container, also when the context fails to refresh and lifecycle stop never runs. */
    @Override
    public void destroy() {
        for (MiniQListenerContainer container : containers) container.stop();
    }
}

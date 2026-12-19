package org.freequantdb.interfaces.sdk;

import org.freequantdb.common.SdkOperation;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.stereotype.Controller;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.HashMap;
import java.util.Map;

/** Only the SDK stdin protocol resolves wire names. No Java services depend on this adapter. */
@Controller
public final class ManagementController implements SmartInitializingSingleton {
    public record Request(String operation, Map<String,Object> args) {}

    private static final MethodType SIGNATURE = MethodType.methodType(Object.class, Map.class);
    private final ConfigurableListableBeanFactory beans;
    private final Map<String, MethodHandle> endpoints = new HashMap<>();

    public ManagementController(ConfigurableListableBeanFactory beans) {
        this.beans = beans;
    }

    @Override
    public void afterSingletonsInstantiated() {
        for (String name : beans.getSingletonNames()) {
            Object bean = beans.getSingleton(name);
            if (bean == null || !bean.getClass().getName().startsWith("org.freequantdb.")) continue;
            for (var method : bean.getClass().getMethods()) {
                var binding = method.getAnnotation(SdkOperation.class);
                if (binding == null) continue;
                try {
                    var target = MethodHandles.publicLookup().unreflect(method).bindTo(bean).asType(SIGNATURE);
                    if (endpoints.putIfAbsent(binding.value(), target) != null)
                        throw new IllegalStateException("Duplicate SDK binding: " + binding.value());
                } catch (IllegalAccessException error) {
                    throw new IllegalStateException("Invalid SDK binding: " + method, error);
                }
            }
        }
    }

    public Object handle(Request request) {
        var target = endpoints.get(request.operation());
        if (target == null || request.args() == null) throw new IllegalArgumentException("Invalid management operation");
        try {
            return target.invokeExact(request.args());
        } catch (RuntimeException | Error error) {
            throw error;
        } catch (Throwable error) {
            throw new IllegalStateException("SDK request failed", error);
        }
    }
}

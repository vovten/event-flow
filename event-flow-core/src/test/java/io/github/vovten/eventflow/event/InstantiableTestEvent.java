package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * Public test fixture: an {@link Event} implementor with a public no-arg
 * constructor, exercising type-level channel resolution through the interface
 * path (startup validation instantiates such types reflectively).
 */
public class InstantiableTestEvent implements Event {

    @Override
    public Class<?> type() {
        return InstantiableTestEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.NONE;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(BroadcastEventChannel.class);
    }
}
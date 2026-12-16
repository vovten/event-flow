package io.github.vovten.eventflow.arch;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/**
 * Architecture guards for the {@code event-flow-core} module.
 * <p>
 * The guards come in two layers:
 * <ul>
 *   <li><b>Enforced rules</b> — hold today and must keep holding. A violation is a regression:
 *       the offending dependency is wrong, not the rule.</li>
 *   <li><b>Frozen edges</b> — the package-level dependencies that exist today, written down
 *       explicitly. A <em>new</em> edge fails the build; removing one is always allowed, so the
 *       debt can be paid down incrementally. When an edge disappears for good, delete it from the
 *       map so it cannot quietly come back.</li>
 * </ul>
 * <p>
 * Edges are frozen at top-level package granularity on purpose. Freezing individual classes would
 * mean re-listing every class that moves during a refactor, and the guard would be deleted within a
 * month. Freezing edges keeps the rule short enough to read and strict enough to matter.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@AnalyzeClasses(packages = ArchitectureRulesTest.BASE_PACKAGE,
        importOptions = ImportOption.DoNotIncludeTests.class)
public class ArchitectureRulesTest {

    static final String BASE_PACKAGE = "io.github.vovten.eventflow";

    private static final String BASE = BASE_PACKAGE + ".";
    private static final String ALL = BASE_PACKAGE + "..";

    private static final String EVENT = BASE + "event..";
    private static final String CHANNEL = BASE + "channel..";
    private static final String LIFECYCLE = BASE + "lifecycle..";
    private static final String PUBLISHER = BASE + "publisher..";
    private static final String DISPATCHER = BASE + "dispatcher..";
    private static final String TRANSPORT = BASE + "transport..";
    private static final String SERIALIZATION = BASE + "serialization..";
    private static final String REGISTRY = BASE + "registry..";
    private static final String RETRY = BASE + "retry..";
    private static final String STORE = BASE + "store..";
    private static final String UTIL = BASE + "util..";
    private static final String LOGGING = BASE + "logging..";

    /**
     * The dependency edges that exist in the codebase today, keyed by origin package and valued by
     * the packages it is allowed to reach.
     * <p>
     * Every entry here is either a legitimate direction or a known piece of debt that is too
     * expensive to remove in one step. The guard does not distinguish between the two — it only
     * guarantees the set does not grow.
     */
    private static final Map<String, Set<String>> FROZEN_EDGES = Map.of(
            // Top-level facade interfaces (EventHandler, EventListener, EventSubscriber).
            "",
            Set.of("dispatcher", "event", "retry"),
            // Known debt: Event.channels() and Envelope's channel resolution keep the routing
            // abstraction visible from the event package.
            "event",
            Set.of("channel"),
            // Known debt: the coordination layer. Still reaches into the persistence package for
            // status transitions and stored-event snapshots.
            "lifecycle",
            Set.of("channel", "dispatcher", "event", "publisher", "retry", "store", "transport", "util"),
            // Known debt: the publishing stack reaches into lifecycle and storage through the
            // transactional and outbox publishers.
            "publisher",
            Set.of("channel", "event", "lifecycle", "logging", "serialization", "store", "transport", "util"),
            // The persistence layer: stored-event snapshots, status transitions and schema support.
            // It has no outgoing edges inside the library and must stay that way.
            "store",
            Set.of(),
            // Known debt: transport logging goes through util helpers.
            "transport",
            Set.of("event", "serialization", "util"),
            // The structured-logging helpers. They read event metadata and nothing else.
            "logging",
            Set.of("event"));

    // ---------------------------------------------------------------- enforced

    /**
     * {@code retry} holds the retry vocabulary (policies, kinds, metadata). It is consumed by
     * everything else and must therefore stay at the bottom of the stack.
     */
    @ArchTest
    static final ArchRule retry_stays_at_the_bottom =
            noClasses().that().resideInAPackage(RETRY)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            CHANNEL, LIFECYCLE, PUBLISHER, DISPATCHER, TRANSPORT, SERIALIZATION, REGISTRY, UTIL)
                    .because("retry is a leaf package: only event is allowed to be a dependency");

    /**
     * {@code serialization} converts payloads and must not know about routing or storage.
     */
    @ArchTest
    static final ArchRule serialization_knows_only_events =
            noClasses().that().resideInAPackage(SERIALIZATION)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            CHANNEL, LIFECYCLE, PUBLISHER, DISPATCHER, TRANSPORT, RETRY, REGISTRY, UTIL)
                    .because("serialization is transport- and storage-agnostic");

    /**
     * {@code registry} maps event types to handlers. It must not drag in routing or persistence.
     */
    @ArchTest
    static final ArchRule registry_knows_only_events_and_retry =
            noClasses().that().resideInAPackage(REGISTRY)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            CHANNEL, LIFECYCLE, PUBLISHER, DISPATCHER, TRANSPORT, SERIALIZATION, UTIL)
                    .because("the handler registry only needs event types plus retry policy metadata");

    /**
     * {@code channel} is a routing abstraction: it may reach down to events and transports, never
     * up to publishers, lifecycle or dispatching.
     */
    @ArchTest
    static final ArchRule channel_does_not_reach_upwards =
            noClasses().that().resideInAPackage(CHANNEL)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            LIFECYCLE, PUBLISHER, DISPATCHER, SERIALIZATION, REGISTRY, UTIL)
                    .because("a channel is a transport selector, not a publisher or a dispatcher");

    /**
     * {@code dispatcher} is the inbound side. It must not depend on the publishing stack or on
     * lifecycle bookkeeping; lifecycle coordination lives one layer above it.
     */
    @ArchTest
    static final ArchRule dispatcher_does_not_touch_the_publishing_stack =
            noClasses().that().resideInAPackage(DISPATCHER)
                    .should().dependOnClassesThat().resideInAnyPackage(CHANNEL, PUBLISHER, LIFECYCLE, SERIALIZATION)
                    .because("dispatch consumes events and returns ack results; publication is the caller's job");

    /**
     * {@code store} is the persistence leaf: it must not reach into routing, lifecycle coordination,
     * dispatching or publishing. Anything that needs the store depends on it, never the reverse.
     */
    @ArchTest
    static final ArchRule store_stays_a_leaf =
            noClasses().that().resideInAPackage(STORE)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            CHANNEL, LIFECYCLE, PUBLISHER, DISPATCHER, TRANSPORT, SERIALIZATION, REGISTRY, RETRY, UTIL)
                    .because("the persistence layer must not know who publishes, dispatches or retries");

    /**
     * {@code util} is a helper package. It may lean on events and serialization but must not pull
     * infrastructure in, otherwise every consumer inherits it.
     */
    @ArchTest
    static final ArchRule util_stays_infrastructure_free =
            noClasses().that().resideInAPackage(UTIL)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            CHANNEL, LIFECYCLE, PUBLISHER, DISPATCHER, TRANSPORT, RETRY, REGISTRY)
                    .because("helpers must not depend on the machinery that calls them");

    /**
     * {@code logging} holds the shared structured-logging helpers used by the publisher and the
     * dispatcher. It reads event metadata and must not reach into the machinery that logs.
     */
    @ArchTest
    static final ArchRule logging_stays_a_leaf =
            noClasses().that().resideInAPackage(LOGGING)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            CHANNEL, LIFECYCLE, PUBLISHER, DISPATCHER, TRANSPORT, SERIALIZATION, REGISTRY, RETRY, STORE, UTIL)
                    .because("logging helpers are consumed by every layer and must not depend on any of them");

    /**
     * {@code event-flow-core} is framework-neutral by contract: Spring lives in the
     * {@code event-flow-spring} module only.
     */
    @ArchTest
    static final ArchRule core_is_spring_free =
            noClasses().that().resideInAnyPackage(ALL)
                    .should().dependOnClassesThat().resideInAnyPackage("org.springframework..")
                    .because("Spring integration is confined to the event-flow-spring module");

    /**
     * Kafka is an optional transport. Only the transport packages may touch it.
     * <p>
     * {@code DefaultRetryClassifier} is the single known exception: it inspects Kafka error types to
     * decide retryability, which hard-wires the client into the publishing stack. Removing that
     * dependency is a prerequisite for splitting {@code event-flow-kafka} into its own module.
     */
    @ArchTest
    static final ArchRule kafka_is_confined_to_the_transport =
            noClasses().that().resideInAnyPackage(ALL)
                    .and().resideOutsideOfPackages(TRANSPORT)
                    .and().doNotHaveFullyQualifiedName(BASE + "publisher.DefaultRetryClassifier")
                    .should().dependOnClassesThat().resideInAnyPackage("org.apache.kafka..")
                    .because("kafka-clients is an 8.7 MB dependency that non-Kafka users should not require");

    // ------------------------------------------------------------- frozen edges

    /**
     * The {@code event} package must not grow new outgoing dependencies.
     */
    @ArchTest
    static final ArchRule event_edges_are_frozen = freezeEdges("event");

    /**
     * The {@code lifecycle} package must not grow new outgoing dependencies.
     */
    @ArchTest
    static final ArchRule lifecycle_edges_are_frozen = freezeEdges("lifecycle");

    /**
     * The {@code publisher} package must not grow new outgoing dependencies.
     */
    @ArchTest
    static final ArchRule publisher_edges_are_frozen = freezeEdges("publisher");

    /**
     * The {@code transport} package must not grow new outgoing dependencies.
     */
    @ArchTest
    static final ArchRule transport_edges_are_frozen = freezeEdges("transport");

    /**
     * The {@code store} package must not grow new outgoing dependencies.
     */
    @ArchTest
    static final ArchRule store_edges_are_frozen = freezeEdges("store");

    /**
     * The {@code logging} package must not grow new outgoing dependencies.
     */
    @ArchTest
    static final ArchRule logging_edges_are_frozen = freezeEdges("logging");

    // ------------------------------------------------------------------- helper

    /**
     * Builds a rule that allows the origins recorded in {@link #FROZEN_EDGES} and rejects any other
     * origin package reaching outside into the library.
     * <p>
     * Only targets inside {@code io.github.vovten.eventflow} count, and only at top-level package
     * granularity: {@code lifecycle.retry.store} is reported as {@code lifecycle}. The module root
     * is always visible — it holds the {@code EventHandler} / {@code EventListener} facade
     * interfaces, which every layer is meant to implement or reference.
     *
     * @param origin top-level package name to guard, or the empty string for the module root
     * @return a rule that fails on any dependency edge not present in the frozen set
     */
    private static ArchRule freezeEdges(String origin) {
        String pattern = origin.isEmpty() ? BASE_PACKAGE : BASE + origin + "..";
        Set<String> allowed = FROZEN_EDGES.getOrDefault(origin, Set.of());
        String description = "package '" + (origin.isEmpty() ? "<root>" : origin) + "' must not grow new outgoing edges";

        return classes().that().resideInAPackage(pattern)
                .should(new ArchCondition<JavaClass>(description) {
                    @Override
                    public void check(JavaClass item, ConditionEvents events) {
                        Set<String> offenders = new TreeSet<>();
                        item.getDirectDependenciesFromSelf().forEach(dep -> {
                            String target = topLevelPackageOf(dep.getTargetClass());
                            if (target == null || target.isEmpty() || target.equals(origin)) {
                                return;
                            }
                            if (!allowed.contains(target)) {
                                offenders.add(target);
                            }
                        });
                        if (!offenders.isEmpty()) {
                            events.add(SimpleConditionEvent.violated(item,
                                    item.getFullName() + " reaches " + offenders
                                            + " (allowed: " + new TreeSet<>(allowed) + ")"));
                        }
                    }
                });
    }

    /**
     * Returns the first package segment below the library base package, or {@code null} when the
     * class lives outside the library.
     *
     * @param javaClass class to classify
     * @return top-level package name, the empty string for the module root, or {@code null}
     */
    private static String topLevelPackageOf(JavaClass javaClass) {
        String name = javaClass.getPackageName();
        if (!name.startsWith(BASE) && !name.equals(BASE_PACKAGE)) {
            return null;
        }
        String rest = name.equals(BASE_PACKAGE) ? "" : name.substring(BASE.length());
        if (rest.isEmpty()) {
            return "";
        }
        int dot = rest.indexOf('.');
        return dot < 0 ? rest : rest.substring(0, dot);
    }
}

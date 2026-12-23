package com.marketdata.rustsidecar.mapping;

import java.util.List;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingChangedEvent;
import com.marketdata.instrument.canonical.MappingDelta;
import com.marketdata.instrument.canonical.MappingSnapshotEntry;
import com.marketdata.rustsidecar.lifecycle.RustSidecarHealthyEvent;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.protocol.SidecarMessage;

/** One publisher per manager. A wakeup never carries authority to install its own payload. */
@Component
public class RustMappingSyncService {
    private static final Logger log=LoggerFactory.getLogger(RustMappingSyncService.class);
    private final Optional<RustSidecarLifecycleManager> lifecycleManager;
    private final CanonicalInstrumentMappingService mappingService;
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.instrument.kite.KiteMappingAuthority authority;
    private long lastVersion;
    private long lastProcess;
    private long lastActivation;

    public RustMappingSyncService(Optional<RustSidecarLifecycleManager> lifecycleManager,
                                  CanonicalInstrumentMappingService mappingService) {
        this.lifecycleManager=lifecycleManager;
        this.mappingService=mappingService;
    }

    @TransactionalEventListener(phase=TransactionPhase.AFTER_COMMIT, fallbackExecution=true)
    public void onMappingChanged(MappingChangedEvent event) {
        lifecycleManager.ifPresent(m->refresh(m,false));
    }

    @EventListener
    public void onSidecarHealthy(RustSidecarHealthyEvent event) {
        lifecycleManager.filter(m->m==event.lifecycleManager()).ifPresent(m->refresh(m,true));
    }

    @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${marketdata.mapping.reconcile-ms:30000}")
    public void reconcile() {
        lifecycleManager.filter(m->!m.isReadyForProductionFrames()).ifPresent(m->refresh(m,true));
    }

    private synchronized void refresh(RustSidecarLifecycleManager manager, boolean force) {
        if (manager.currentState()!=RustSidecarLifecycleManager.State.HEALTHY) return;
        manager.invalidateMapping();
        long process=manager.incarnation();
        try {
            var active=authority==null ? null : authority.current().filter(a->a.ready()).orElseThrow();
            long activation=active==null?0:active.id();
            var pinned=manager.pinnedRoster();
            if (pinned!=null && active!=null && !pinned.master().equals(active.master()))
                throw new IllegalStateException("Pinned master changed");
            long version=0;
            if (!force && process==lastProcess && activation==lastActivation && lastVersion>0 && pinned==null) {
                var delta=mappingService.buildDeltaSince(lastVersion);
                if (delta.isPresent()) version=delta(manager,delta.get());
            }
            if (version==0) {
                var snapshot=mappingService.buildFullSnapshot();
                var entries=translate(snapshot.entries());
                if (snapshot.version()<=0 || entries.isEmpty() || entries.stream().anyMatch(
                        e->e.status()!=ControlMessage.MappingEntryStatus.ACTIVE))
                    throw new IllegalStateException("Empty or incomplete snapshot");
                var ids=new java.util.HashMap<String,String>();
                for (var e:entries) {
                    if (ids.put(e.provider()+":"+e.providerInstrumentToken(),e.canonicalInstrumentId())!=null)
                        throw new IllegalStateException("Duplicate identity");
                }
                if (active!=null && !authority.matches(active,ids))
                    throw new IllegalStateException("Snapshot disagrees with activation");
                if (pinned!=null) {
                    if (pinned.mapping()!=snapshot.version()) throw new IllegalStateException("Pinned version changed");
                    for (var b:pinned.bindings()) {
                        if (authority!=null && b.provider().equals("KITE") && authority.live(b.security(),false)
                                .filter(row->row.activation()==activation && row.canonical().equals(b.canonical())
                                        && row.venue().equals(b.venue()) && row.segment().equals(b.segment())).isEmpty())
                            throw new IllegalStateException("Pinned listing changed");
                        long token=b.segmentCode()==null?b.security():((long)b.segmentCode()<<32)|b.security();
                        if (!b.canonical().toString().equals(ids.get(b.provider().toLowerCase(java.util.Locale.ROOT)+":"+token)))
                            throw new IllegalStateException("Pinned identity changed");
                    }
                }
                var ack=manager.pushMappingSnapshot(snapshot.version(),entries);
                if (ack==null || !ack.verified() || ack.snapshotVersion()!=snapshot.version()
                        || ack.acceptedEntries()!=entries.size()) throw new IllegalStateException("Unconfirmed snapshot");
                version=snapshot.version();
            }
            if (authority!=null && (authority.syncVersion()!=version
                    || authority.current().filter(a->a.ready() && a.id()==activation).isEmpty()))
                throw new IllegalStateException("Superseded mapping");
            if (!manager.confirmMapping(process,activation,version))
                throw new IllegalStateException("Replaced process");
            lastVersion=version;
            lastProcess=process;
            lastActivation=activation;
        } catch (Exception unavailable) {
            lastVersion=0;
            if (unavailable instanceof InterruptedException) Thread.currentThread().interrupt();
            log.warn("Sidecar mapping withheld ({})",unavailable.getClass().getSimpleName());
        }
    }

    private long delta(RustSidecarLifecycleManager manager,MappingDelta change) throws Exception {
        var entries=translate(change.entries());
        if (entries.isEmpty() || change.baseVersion()!=lastVersion || change.newVersion()<=lastVersion)
            throw new IllegalStateException("Invalid delta");
        var response=manager.pushMappingDelta(lastVersion,change.newVersion(),entries);
        if (response instanceof SidecarMessage.MappingDeltaRejected) return 0;
        if (!(response instanceof SidecarMessage.MappingDeltaAck ack) || !ack.verified()
                || ack.newVersion()!=change.newVersion() || ack.acceptedEntries()!=entries.size())
            throw new IllegalStateException("Unconfirmed delta");
        return ack.newVersion();
    }

    private List<ControlMessage.MappingEntry> translate(List<MappingSnapshotEntry> entries) {
        return entries.stream().map(e->{
            long token=Long.parseLong(e.providerInstrumentId());
            if (token<=0 || !Long.toString(token).equals(e.providerInstrumentId()))
                throw new IllegalStateException("Noncanonical token");
            boolean active=e.status()==com.marketdata.instrument.canonical.MappingEntryStatus.ACTIVE;
            if (active && !java.util.UUID.fromString(e.canonicalInstrumentId()).toString().equals(e.canonicalInstrumentId()))
                throw new IllegalStateException("Invalid canonical identity");
            return new ControlMessage.MappingEntry(e.provider().name().toLowerCase(java.util.Locale.ROOT),token,
                    active?e.canonicalInstrumentId():"",active?ControlMessage.MappingEntryStatus.ACTIVE
                            :ControlMessage.MappingEntryStatus.REVOKED);
        }).toList();
    }
}

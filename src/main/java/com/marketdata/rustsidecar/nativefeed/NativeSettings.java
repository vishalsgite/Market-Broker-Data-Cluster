package com.marketdata.rustsidecar.nativefeed;

import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.Objects;
import java.util.HashSet;

/** Disabled by default. A roster is an explicit approval for one pinned mapping and master. */
public record NativeSettings(
        Path directory, String topic, String group, UUID master, long mapping, List<Binding> bindings,
        int maxFrameBytes, int maxFileBytes, int maxPending, long maxBytes, long reserveBytes,
        int batch, int replayPerSecond, int retryMillis, int maxRetryMillis, int drainMillis, int ackMillis,
        Flush flush) {
    public NativeSettings(Path directory, String topic, String group, UUID master, long mapping, List<Binding> bindings,
                          int maxFrameBytes, int maxFileBytes, int maxPending, long maxBytes, long reserveBytes,
                          int batch, int replayPerSecond, int retryMillis, int maxRetryMillis, int drainMillis, int ackMillis) {
        this(directory,topic,group,master,mapping,bindings,maxFrameBytes,maxFileBytes,maxPending,maxBytes,reserveBytes,
                batch,replayPerSecond,retryMillis,maxRetryMillis,drainMillis,ackMillis,null);
    }

    /** One sealed segment per group. No active-file tail or mutable acknowledgement bitmap. */
    public record Flush(int records, int waitMicros, int queue, boolean deferSocket, Integer admissionWaitMillis) {
        public Flush(int records, int waitMicros, int queue, boolean deferSocket) {
            this(records, waitMicros, queue, deferSocket, null);
        }
        public Flush(int records, int waitMicros, int queue) { this(records,waitMicros,queue,false); }

        @org.springframework.boot.context.properties.bind.ConstructorBinding
        public Flush {
            if ((admissionWaitMillis!=null && admissionWaitMillis<=0) || (deferSocket && records==1) || records < 1 || records > 64 || waitMicros < 0 || waitMicros > 1_000_000 || queue < records)
                throw new IllegalArgumentException("Invalid native flush limits");
        }
    }

    public NativeSettings grouped(int records, int waitMicros, int queue) {
        return new NativeSettings(directory,topic,group,master,mapping,bindings,maxFrameBytes,maxFileBytes,maxPending,
                maxBytes,reserveBytes,batch,replayPerSecond,retryMillis,maxRetryMillis,drainMillis,ackMillis,
                new Flush(records,waitMicros,queue));
    }

    @org.springframework.boot.context.properties.bind.ConstructorBinding
    public NativeSettings {
        Objects.requireNonNull(directory);
        Objects.requireNonNull(master);
        bindings = List.copyOf(bindings);
        if (bindings.isEmpty() || mapping <= 0 || !topic.matches("[A-Za-z0-9_-][A-Za-z0-9._-]{0,248}")
                || group == null || group.isBlank() || maxFrameBytes < 1 || maxFrameBytes > 1048576
                || maxFileBytes < 2048L + 4L * ((maxFrameBytes + 2) / 3) || maxFileBytes > 2097152
                || maxPending <= 0 || maxBytes < maxFileBytes || reserveBytes < 0 || batch <= 0
                || batch > maxPending || replayPerSecond < 1 || retryMillis <= 0 || maxRetryMillis < retryMillis
                || drainMillis < 1 || ackMillis < 1)
            throw new IllegalArgumentException("Invalid native custody settings");
        if (flush==null) flush=new Flush(1,0,1);
        if (flush.queue()>maxPending || flush.records()>batch
                || (long)maxFileBytes*flush.records()>8*1024*1024
                || (long)maxFileBytes*flush.queue()>maxBytes)
            throw new IllegalArgumentException("Native group exceeds custody bounds");
        var keys = new HashSet<String>();
        for (Binding b : bindings)
            if (!keys.add(b.provider + "/" + b.segmentCode + "/" + b.security))
                throw new IllegalArgumentException("Ambiguous native security binding");
    }

    public record Binding(String provider, long security, Integer segmentCode, UUID canonical,
                          String venue, String segment, int priceScale, Terms terms) {
        public Binding(String provider, long security, Integer segmentCode, UUID canonical,
                       String venue, String segment, int priceScale) {
            this(provider,security,segmentCode,canonical,venue,segment,priceScale,null);
        }
        @org.springframework.boot.context.properties.bind.ConstructorBinding
        public Binding {
            Objects.requireNonNull(canonical);
            if (terms == null) terms = Terms.unqualified();
            if (security <= 0 || security > 0xffffffffL || venue.isBlank() || segment.isBlank()
                    || priceScale < 0 || priceScale > 9
                    || !("KITE".equals(provider) && segmentCode == null || "DHAN".equals(provider)
                    && segmentCode != null && segmentCode >= 0 && segmentCode <= 255 && priceScale == 0))
                throw new IllegalArgumentException("Invalid native binding");
        }
    }

    /** Unsupported terms are explicit. No live lot, tick or settlement authority follows from a shadow roster. */
    public record Terms(String revision, String contractVintage, String quantityConvention,
                        String tickRule, String lotAuthority, String calendar, String classification) {
        public Terms {
            for (String term : List.of(revision,contractVintage,quantityConvention,tickRule,lotAuthority,calendar,classification))
                if (term.isBlank()) throw new IllegalArgumentException("Incomplete economic terms");
        }
        static Terms unqualified() {
            return new Terms("unqualified","unqualified","wire","unqualified","unqualified","IST-date","unqualified");
        }
    }

    // One immutable reference pair. Eviction or interleaving settings can only cause a recomputation.
    private record Cached(NativeSettings settings, String digest) {}
    private static volatile Cached last;

    public String authority() {
        Cached cached=last;
        if (cached!=null && cached.settings==this) return cached.digest;
        String result=computeAuthority();
        last=new Cached(this,result);
        return result;
    }

    private String computeAuthority() {
        try {
            var bytes = new java.io.ByteArrayOutputStream();
            var out = new java.io.DataOutputStream(bytes);
            out.writeUTF("MBDC-ordinary-1|packet-3|IST-date|unsigned|binary32|pow10|prior-close|day-zero-unknown");
            out.writeUTF(master.toString());
            out.writeLong(mapping);
            out.writeInt(bindings.size());
            for (Binding b : bindings.stream().sorted(java.util.Comparator.comparing(Binding::provider)
                    .thenComparingLong(Binding::security).thenComparingInt(x -> x.segmentCode==null?-1:x.segmentCode)).toList()) {
                out.writeUTF(b.provider);
                out.writeLong(b.security);
                out.writeInt(b.segmentCode==null?-1:b.segmentCode);
                out.writeUTF(b.canonical.toString());
                out.writeUTF(b.venue);
                out.writeUTF(b.segment);
                out.writeInt(b.priceScale);
                Terms t=b.terms;
                for (String v : List.of(t.revision,t.contractVintage,t.quantityConvention,t.tickRule,
                        t.lotAuthority,t.calendar,t.classification)) out.writeUTF(v);
            }
            return NativeWire.digest(bytes.toByteArray());
        } catch (java.io.IOException invalid) {
            throw new IllegalArgumentException("Cannot encode binding");
        }
    }
}

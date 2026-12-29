package com.marketdata.historical.qualified;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.*;
import java.time.*;
import java.util.*;
import static java.nio.file.StandardOpenOption.*;

/**
 * Private file exchange. Only an independent permissions operator has write access to this root.
 * No session, quote or acquisition component can issue rights. Readers pin immutable snapshots.
 */
public final class AnalyticalJournal {
    static final JsonMapper JSON=JsonMapper.builder().addModule(new JavaTimeModule())
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES,
                    DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES).build();
    public enum Action { GRANT, DENY, DENIED_806, REVOKE, OUTAGE, EXPIRED, RESTORE }
    public enum Field { HISTORY, PRICE, TRADE, OI, VOLUME, BOOK }
    public record Scope(String provider,String account,String product,UUID canonical,Field field) {
        public Scope {
            require(Set.of("kite","dhan").contains(provider) && !account.isBlank() && !product.isBlank()
                    && canonical!=null && field!=null,"SCOPE");
        }
    }
    public record Decision(UUID id,UUID predecessor,Scope scope,Action action,Instant known,Instant from,Instant until,
                           String issuer,String evidence,String entitlement,JsonNode contract,UUID master,String roster,
                           String generation,LocalDate session,String clock,String unit,String counter,String position,
                           boolean privateUse,boolean history,boolean candle,boolean retention,boolean healthy,
                           boolean continuous,String closure) {
        public Decision {
            Objects.requireNonNull(action);
            Objects.requireNonNull(scope);
            require(id!=null && known!=null && from.isBefore(until) && !issuer.isBlank() && !evidence.isBlank(),"DECISION");
            contract=contract.deepCopy();
            if(action==Action.GRANT || action==Action.RESTORE) {
                require(privateUse && retention && healthy && continuous && master!=null && session!=null
                        && !roster.isBlank() && !entitlement.isBlank() && !generation.isBlank()
                        && !position.isBlank() && !unit.isBlank() && !counter.isBlank()
                        && scope.canonical.toString().equals(contract.path("canonicalId").asText())
                        && Set.of("EXCHANGE","LAST_TRADE","ARCHIVE").contains(clock)
                        && (scope.field!=Field.HISTORY || history && candle && clock.equals("ARCHIVE"))
                        && (action!=Action.RESTORE || closure!=null && !closure.isBlank()),"OBLIGATIONS");
            }
        }
        @Override public JsonNode contract() { return contract.deepCopy(); }
        boolean positive() { return action==Action.GRANT || action==Action.RESTORE; }
    }
    public record Snapshot(String schema,List<Decision> decisions) {
        public Snapshot {
            require("mbdc-authority-v1".equals(schema),"SCHEMA");
            decisions=List.copyOf(decisions);
            var heads=new HashMap<Scope,Decision>();
            var seen=new HashSet<UUID>();
            for(var d:decisions) {
                var old=heads.put(d.scope,d);
                require(seen.add(d.id) && Objects.equals(d.predecessor,old==null?null:old.id)
                        && (old==null || !d.known.isBefore(old.known)),"AUTHORITY_CHAIN");
                if(d.positive()) require((d.action==Action.RESTORE)==(old!=null && !old.positive()),"RESTORATION");
            }
        }
    }
    public record Observation(String account,String product,String roster,String position,
                              com.marketdata.observation.MarketObservation source) {
        public Observation {
            require(!account.isBlank() && !product.isBlank() && !roster.isBlank() && !position.isBlank()
                    && source.scope().role()==com.marketdata.observation.MarketObservation.Role.LIVE
                    && source.delivery().provider().equals(source.scope().provider())
                    && source.delivery().generation().equals(source.scope().generation()),"OBSERVATION");
        }
    }
    /** Independent evidence stream. An observation carries no grant by construction. */
    public String capture(List<Observation> observations,int maxRows) throws IOException {
        require(!observations.isEmpty() && observations.size()<=maxRows,"ROW_BUDGET");
        return seal(root,limit,Map.of("schema","mbdc-fields-v1","observations",List.copyOf(observations)));
    }

    private final Path root;
    private final int limit;
    private final Set<String> issuers;
    public AnalyticalJournal(Path root,int limit,Set<String> issuers) {
        require(Files.isDirectory(root) && limit>0 && limit<Integer.MAX_VALUE,"STORE");
        this.root=root;
        this.limit=limit;
        this.issuers=Set.copyOf(issuers);
    }
    static void require(boolean ok,String reason) {
        if(!ok) throw new IllegalArgumentException(reason);
    }
    static String hash(byte[] payload) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload)); }
        catch(NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }
    static byte[] load(Path path,int limit) throws IOException {
        try(var in=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes=in.readNBytes(limit+1);
            require(bytes.length<=limit,"BYTE_LIMIT");
            return bytes;
        }
    }
    private static void write(Path dest,byte[] bytes) throws IOException {
        var tmp=Files.createTempFile(dest.getParent(),"pending",".tmp");
        try {
            try(var file=FileChannel.open(tmp,WRITE)) {
                var buf=java.nio.ByteBuffer.wrap(bytes);
                while(buf.hasRemaining()) file.write(buf);
                file.force(true);
            }
            Files.move(tmp,dest,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(tmp); }
    }
    static String seal(Path root,int limit,Object value) throws IOException {
        byte[] bytes=JSON.writeValueAsBytes(value);
        require(bytes.length<=limit,"BYTE_LIMIT");
        String digest=hash(bytes);
        Path file=root.resolve(digest+".json");
        if(Files.exists(file)) require(Arrays.equals(bytes,load(file,limit)),"OBJECT_CONFLICT");
        else write(file,bytes);
        return digest;
    }
    public Snapshot read() throws IOException {
        var head=load(root.resolve("authority.json"),limit);
        require(Arrays.equals(head,load(root.resolve(hash(head)+".json"),limit)),"DAMAGED_HEAD");
        var snap=JSON.readValue(head,Snapshot.class);
        require(snap.decisions.stream().allMatch(d->issuers.contains(d.issuer)),"UNKNOWN_ISSUER");
        return snap;
    }
    /** Explicit expected head prevents accidental reinitialization after loss or competing writes. */
    public String append(String expected,List<Decision> events) throws IOException {
        try(var file=FileChannel.open(root.resolve("authority.lock"),CREATE,WRITE);
            var lock=file.lock()) {
            var path=root.resolve("authority.json");
            var batch=new ArrayList<Decision>();
            if(Files.exists(path)) {
                require(hash(load(path,limit)).equals(expected),"STALE_WRITER");
                batch.addAll(read().decisions);
            } else require("INITIALIZE".equals(expected) && Files.notExists(root.resolve("initialized")),"HEAD_MISSING");
            var byId=new HashMap<UUID,Decision>();
            batch.forEach(d->byId.put(d.id,d));
            for(var d:events) {
                require(issuers.contains(d.issuer),"UNKNOWN_ISSUER");
                var prior=byId.putIfAbsent(d.id,d);
                if(prior==null) batch.add(d);
                else require(prior.equals(d),"CONFLICTING_RETRY");
            }
            var next=new Snapshot("mbdc-authority-v1",batch);
            var digest=seal(root,limit,next);
            if(Files.notExists(root.resolve("initialized"))) Files.createFile(root.resolve("initialized"));
            write(path,JSON.writeValueAsBytes(next));
            return digest;
        }
    }
}

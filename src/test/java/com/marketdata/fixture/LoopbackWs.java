package com.marketdata.fixture;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

/** One ephemeral IPv4 loopback connection per peer. Supports FIN, continuation
 * and control traffic, including observing the client's masked text commands. */
public final class LoopbackWs implements AutoCloseable {
    private final ServerSocket server = new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"));
    private final CompletableFuture<Socket> connected = new CompletableFuture<>();
    private final List<String> messages = new CopyOnWriteArrayList<>();
    private volatile boolean closed;
    private final CompletableFuture<Void> finished = new CompletableFuture<>();

    public LoopbackWs() throws IOException { this(CompletableFuture.completedFuture(null)); }

    public LoopbackWs(CompletableFuture<Void> allowCloseReply) throws IOException {
        Thread.ofVirtual().start(() -> {
            try (var client=server.accept()) {
                client.setTcpNoDelay(true);
                var in=new DataInputStream(client.getInputStream());
                var header = new StringBuilder();
                while (header.length()<16384 && !header.toString().endsWith("\r\n\r\n"))
                    header.append((char)in.readUnsignedByte());
                String key=header.toString().lines().filter(l -> l.regionMatches(true,0,
                        "Sec-WebSocket-Key:",0,18)).findFirst().orElseThrow().substring(18).trim();
                String response=Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII)));
                client.getOutputStream().write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                        +"Connection: Upgrade\r\nSec-WebSocket-Accept: "+response+"\r\n\r\n")
                        .getBytes(StandardCharsets.US_ASCII));
                connected.complete(client);
                while (!closed) {
                    int code=in.read();
                    if (code<0) break;
                    int meta=in.readUnsignedByte();
                    long size=switch(meta&127) {
                        case 126 -> in.readUnsignedShort();
                        case 127 -> in.readLong();
                        default -> meta&127;
                    };
                    if ((meta & 128)==0 || size<0 || size>1048576) throw new IOException("Invalid client frame");
                    byte[] mask=new byte[4], data=new byte[(int)size];
                    in.readFully(mask);
                    in.readFully(data);
                    for (int i=0;i<data.length;i++) data[i]^=mask[i%4];
                    if (code==0x81) messages.add(new String(data,StandardCharsets.UTF_8));
                    if (code==0x89) send(0x8a,data);
                    if (code==0x88) {
                        allowCloseReply.get(30,TimeUnit.SECONDS);
                        send(0x88,data);
                        break;
                    }
                }
                finished.complete(null);
            } catch (Exception e) {
                connected.completeExceptionally(e);
                if (!closed) finished.completeExceptionally(e);
                else finished.complete(null);
            }
        });
    }

    public URI uri() { return URI.create("ws://127.0.0.1:"+server.getLocalPort()); }
    public List<String> messages() { return List.copyOf(messages); }
    public void awaitUpgrade() throws Exception { connected.get(45,TimeUnit.SECONDS); }
    public void binary(byte[] bytes) throws Exception { send(0x82,bytes); }

    public synchronized void send(int opcode,byte[] bytes) throws Exception {
        var frame=new ByteArrayOutputStream();
        var out=new DataOutputStream(frame);
        out.writeByte(opcode);
        if (bytes.length<126) out.writeByte(bytes.length);
        else if (bytes.length<=65535) { out.writeByte(126); out.writeShort(bytes.length); }
        else { out.writeByte(127); out.writeLong(bytes.length); }
        out.write(bytes);
        connected.get(10,TimeUnit.SECONDS).getOutputStream().write(frame.toByteArray());
    }

    public void awaitClosed() throws Exception { finished.get(10,TimeUnit.SECONDS); }

    @Override public void close() throws Exception {
        closed=true;
        server.close();
        if (!connected.isCompletedExceptionally() && connected.isDone()) connected.join().close();
        finished.get(10,TimeUnit.SECONDS);
    }
}

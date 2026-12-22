package com.marketdata.rustsidecar.nativefeed;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.SplittableRandom;

/** Synthetic standard v2 messages. Provider time is a simulated session clock. */
public final class TransitionTape {
    private static final int[] CYCLE={6,2,2,4,4,4,8,8,8,5,2,8,4,5,8,2};
    private final int[] visits, phase, order;
    private final int[][][] edges;
    private final int[] previous;
    private final int rate;
    private final boolean hot;

    public TransitionTape(int instruments,int rate,boolean hot) {
        this.rate=rate;
        this.hot=hot;
        visits=new int[instruments];
        phase=new int[instruments];
        previous=new int[instruments];
        order=new int[instruments];
        edges=new int[instruments][9][9];
        var random=new SplittableRandom(300477);
        for(int k=0;k<instruments;k++){
            phase[k]=random.nextInt(CYCLE.length);
            int j=random.nextInt(k+1);
            order[k]=order[j];
            order[j]=k;
        }
    }

    public byte[] next(int i) {
        int k=hot && i%3!=2 ? i%3 : order[(hot?i/3:i)%order.length];
        int v=visits[k]++ + phase[k], slot=v%CYCLE.length;
        int code=CYCLE[slot], round=v/CYCLE.length;
        edges[k][previous[k]][code]++;
        previous[k]=code;
        int n=switch(code){case 5->12;case 6,2->16;case 4->50;default->162;};
        var b=ByteBuffer.allocate(n).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte)code).putShort((short)n).put((byte)2).putInt(k+1);
        int oi=500+round;
        float price=120.25f+(slot>=2?.25f:0);
        if(code==5) return b.putInt(oi).array();
        if(code==6) return b.putFloat(119).putInt(490).array();
        // Keep source time fixed for isolated field changes and the intentional repeat.
        int seconds=1750046400+Math.max(0,(i-Math.min(slot,8)*order.length)/rate);
        if(slot==15)seconds-=5;
        b.putFloat(price);
        if(code==2)return b.putInt(seconds).array();
        b.putShort((short)1).putInt(seconds).putFloat(120).putInt(100+2*round+(slot>=4?1:0)).putInt(50).putInt(60);
        if(code==8)b.putInt(oi).putInt(oi+100).putInt(0);
        b.putFloat(110).putFloat(0).putFloat(130+round+(slot>=5?1:0)).putFloat(90);
        if(code==8)for(int j=0;j<5;j++)
            b.putInt(j==0 && slot>=7?2:1).putInt(2).putShort((short)1).putShort((short)1).putFloat(119-j).putFloat(121+j);
        return b.array();
    }

    public void verify(boolean print) {
        for(int k=0;k<edges.length;k++){
            for(int j=0;j<CYCLE.length;j++){
                int a=CYCLE[j],b=CYCLE[(j+1)%CYCLE.length];
                if(edges[k][a][b]==0)throw new AssertionError("missing transition on "+(k+1)+" "+a+"->"+b);
            }
            if(print)for(int i=0;i<9;i++)for(int j=0;j<9;j++)
                if(edges[k][i][j]>0)System.out.printf("EDGE %d %d %d %d%n",k+1,i,j,edges[k][i][j]);
        }
    }

    public static void main(String[] args) {
        var tape=new TransitionTape(48,1030,false);
        for(int i=0;i<61800;i++)tape.next(i);
        tape.verify(true);
    }
}

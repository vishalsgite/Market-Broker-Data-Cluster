import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.config.application.JacksonConfig;
import java.util.HexFormat;

public class GoldenExport {
    public static void main(String[] args) throws Exception {
        var json = new JacksonConfig().objectMapper();
        for (int size : new int[]{8,28,32,44,184,188}) {
            for (int pos = -4; pos < size; pos += 4) {
                byte[] input = KiteObservationTest.frame(size);
                if (pos >= 0) {
                    boolean orders = pos >= 64 && pos < 184 && (pos-64)%12 == 8;
                    input[4+pos+(orders?1:3)] ^= 1;
                }
                System.out.println("GOLD "+size+" "+pos+" "+HexFormat.of().formatHex(input)+" "+
                        json.writeValueAsString(KiteObservationTest.tick(input)));
            }
        }
    }
}

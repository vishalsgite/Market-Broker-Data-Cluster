import org.junit.platform.launcher.core.*;
import org.junit.platform.launcher.listeners.*;
import org.junit.platform.engine.discovery.DiscoverySelectors;
public class Audit {
  public static void main(String[] tests) throws Exception {
    var builder=LauncherDiscoveryRequestBuilder.request();
    for(String name:tests) builder.selectors(name.contains("#") ? DiscoverySelectors.selectMethod(name) : DiscoverySelectors.selectClass(name));
    var results=new SummaryGeneratingListener();
    LauncherFactory.create().execute(builder.build(),results);
    var summary=results.getSummary();
    var out=new java.io.PrintWriter(System.out,true);
    summary.printFailuresTo(out);
    summary.printTo(out);
    System.exit(summary.getTotalFailureCount()==0 && summary.getTestsSucceededCount()>0 && summary.getTestsSkippedCount()==0 ? 0 : 1);
  }
}
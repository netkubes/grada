// Golden bytes from the Java client's generated message classes.
//
// stdin, one case per line:  name <TAB> MessageName <TAB> version <TAB> json
// (MessageName as in the schemas: MetadataRequest, FetchResponse...).
// stdout, the same line with the serialized bytes in hex appended.
// `versions` as the only argument prints each API's supported version range,
// `errors` the error codes.
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;

public class Golden {
  public static void main(String[] args) throws Exception {
    if (args.length > 0 && args[0].equals("versions")) {
      for (ApiKeys k : ApiKeys.values())
        System.out.println(k.id + "\t" + k.name() + "\t" + k.oldestVersion() + "\t" + k.latestVersion()
            + "\t" + k.messageType.lowestSupportedVersion() + "\t" + k.messageType.highestSupportedVersion(true));
      return;
    }
    if (args.length > 0 && args[0].equals("errors")) {
      for (org.apache.kafka.common.protocol.Errors e : org.apache.kafka.common.protocol.Errors.values())
        System.out.println(e.code() + "\t" + e.name());
      return;
    }
    ObjectMapper mapper = new ObjectMapper();
    BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
    String line;
    while ((line = in.readLine()) != null) {
      if (line.isBlank() || line.startsWith("#")) continue;
      String[] f = line.split("\t", 4);
      short version = Short.parseShort(f[2]);
      JsonNode json = mapper.readTree(f[3]);
      StringBuilder hex = new StringBuilder();
      try {
        // request and response messages end in Data; the consumer protocol ones do not
        Class<?> conv;
        try {
          conv = Class.forName("org.apache.kafka.common.message." + f[1] + "DataJsonConverter");
        } catch (ClassNotFoundException e) {
          conv = Class.forName("org.apache.kafka.common.message." + f[1] + "JsonConverter");
        }
        Method read = conv.getMethod("read", JsonNode.class, short.class);
        Message msg = (Message) read.invoke(null, json, version);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buf = ByteBuffer.allocate(msg.size(cache, version));
        msg.write(new ByteBufferAccessor(buf), cache, version);
        buf.flip();
        while (buf.hasRemaining()) hex.append(String.format("%02x", buf.get()));
      } catch (Exception e) {
        Throwable cause = e.getCause() != null ? e.getCause() : e;
        System.err.println("ERROR " + f[0] + " v" + f[2] + ": " + cause);
        continue;
      }
      System.out.println(line + "\t" + hex);
    }
  }
}

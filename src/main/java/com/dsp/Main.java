package com.dsp;

import java.util.Arrays;

// Single entry point for cluster steps, so the step never depends on the jar's manifest
// Main-Class (which is the launcher, EMRDriver).
//   java -cp <jar>:$(hadoop classpath) com.dsp.Main preflight <s3 path>
//   java -cp <jar>:$(hadoop classpath) com.dsp.Main pairs|stripes <input> <output> <stopwords>
public class Main {

  public static void main(String[] args) throws Exception {
    if (args.length == 0) {
      System.err.println("usage: com.dsp.Main preflight|pairs|stripes <args...>");
      System.exit(2);
    }
    String[] rest = Arrays.copyOfRange(args, 1, args.length);
    switch (args[0]) {
      case "preflight":
        LzoPreflight.main(rest);
        break;
      case "pairs":
        NgramParserPairs.main(rest);
        break;
      case "stripes":
        NgramParserStripes.main(rest);
        break;
      default:
        System.err.println("unknown command: " + args[0]);
        System.exit(2);
    }
  }
}

package com.dsp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.util.ReflectionUtils;

// Preflight for the production corpus: prints the SequenceFile key/value classes and the
// codec, then reads and prints exactly one record. Fails if the LZO codec is missing.
// Run on EMR:  hadoop jar dsp-assignment-2.jar com.dsp.LzoPreflight <s3 path>
public class LzoPreflight {

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    Path path = new Path(args[0]);
    try (SequenceFile.Reader reader = new SequenceFile.Reader(conf, SequenceFile.Reader.file(path))) {
      System.out.println("key class:   " + reader.getKeyClassName());
      System.out.println("value class: " + reader.getValueClassName());
      System.out.println("block compressed: " + reader.isBlockCompressed());
      System.out.println("codec: " + (reader.getCompressionCodec() == null
          ? "none" : reader.getCompressionCodec().getClass().getName()));
      Writable key = (Writable) ReflectionUtils.newInstance(reader.getKeyClass(), conf);
      Writable value = (Writable) ReflectionUtils.newInstance(reader.getValueClass(), conf);
      if (reader.next(key, value)) {
        System.out.println("first key:   " + key);
        System.out.println("first value: " + value);
      } else {
        System.out.println("file has no records");
      }
    }
  }
}

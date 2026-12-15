import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Hadoop MapReduce job #1: number of events per type (view / addtocart / transaction)
 * on RetailRocket events.csv.  Usage: hadoop jar mr.jar EventCountJob <in> <out>
 */
public class EventCountJob {

  public static class EventMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
    private static final LongWritable ONE = new LongWritable(1);
    private final Text outKey = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
      String[] p = value.toString().split(",", -1);
      if (p.length < 4 || p[0].equals("timestamp")) return;        // skip header / bad rows
      String ev = p[2].trim();
      if (ev.equals("view") || ev.equals("addtocart") || ev.equals("transaction")) {
        outKey.set(ev);
        ctx.write(outKey, ONE);
      }
    }
  }

  public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
    @Override
    protected void reduce(Text key, Iterable<LongWritable> vals, Context ctx) throws IOException, InterruptedException {
      long sum = 0;
      for (LongWritable v : vals) sum += v.get();
      ctx.write(key, new LongWritable(sum));
    }
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 2) { System.err.println("Usage: EventCountJob <in> <out>"); System.exit(2); }
    Job job = Job.getInstance(new Configuration(), "ecommerce event count");
    job.setJarByClass(EventCountJob.class);
    job.setMapperClass(EventMapper.class);
    job.setCombinerClass(SumReducer.class);
    job.setReducerClass(SumReducer.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(LongWritable.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}

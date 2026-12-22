import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {

    public static class Map extends Mapper<Object, Text, Text, IntWritable> {
        private final Text word = new Text();
        private static final IntWritable ONE = new IntWritable(1);

        @Override
        protected void map(Object key, Text value, Context ctx) throws IOException, InterruptedException {
            var line = value.toString().trim();
            if (line.isBlank()) return; // Java 11: skips whitespace-only lines fast
            
            for (var w : line.split("\\s+")) {
                word.set(w);
                ctx.write(word, ONE);
            }
        }
    }

    public static class Reduce extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable result = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> vals, Context ctx) throws IOException, InterruptedException {
            int sum = 0;
            for (var v : vals) sum += v.get();
            result.set(sum);
            ctx.write(key, result);
        }
    }

    public static void main(String[] args) throws Exception {
        var job = Job.getInstance(new Configuration(), "WordCount");
        job.setJarByClass(WordCount.class);
        job.setMapperClass(Map.class);
        job.setCombinerClass(Reduce.class);
        job.setReducerClass(Reduce.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}


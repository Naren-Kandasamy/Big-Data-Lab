import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Locale;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class LogParser {

    public static class LogMapper extends Mapper<Object, Text, Text, IntWritable> {
        private final static IntWritable one = new IntWritable(1);
        private Text outKey = new Text();
        private MultipleOutputs mos;
        private SimpleDateFormat inFormat = new SimpleDateFormat("dd/MMM/yyyy:HH:mm:ss Z", Locale.ENGLISH);
        private SimpleDateFormat yearFormat = new SimpleDateFormat("yyyy");
        private SimpleDateFormat monthFormat = new SimpleDateFormat("MMM-yyyy", Locale.ENGLISH);
        private SimpleDateFormat hourFormat = new SimpleDateFormat("HH");

        @Override
        protected void setup(Context context) {
            mos = new MultipleOutputs(context);
        }

        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String log = value.toString();
            String[] parts = log.split("\"");
            if (parts.length < 3) return;

            // 1. Filter non-2XX status codes
            String[] statusParts = parts[2].trim().split(" ");
            if (statusParts.length >= 1 && !statusParts[0].startsWith("2")) {
                mos.write("filtered", value, new Text(""));
            }

            // 2. Emit URL
            String[] requestParts = parts[1].trim().split(" ");
            if (requestParts.length > 1) {
                outKey.set("URL:" + requestParts[1]);
                context.write(outKey, one);
            }

            // 3. Emit Month and Hour for 2022
            if (parts[0].contains("[") && parts[0].contains("]")) {
                String timestamp = parts[0].split("\\[")[1].split("\\]")[0];
                try {
                    Date date = inFormat.parse(timestamp);
                    if ("2022".equals(yearFormat.format(date))) {
                        outKey.set("MONTH:" + monthFormat.format(date));
                        context.write(outKey, one);
                        outKey.set("HOUR:" + hourFormat.format(date));
                        context.write(outKey, one);
                    }
                } catch (Exception e) {
                    // Skip malformed timestamps
                }
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            mos.close();
        }
    }

    public static class LogReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private MultipleOutputs<Text, IntWritable> mos;
        private IntWritable result = new IntWritable();
        private Text cleanKey = new Text();

        @Override
        protected void setup(Context context) {
            mos = new MultipleOutputs(context);
        }

        public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            String k = key.toString();
            if (k.startsWith("URL:")) {
                cleanKey.set(k.substring(4));
                mos.write("url", cleanKey, result);
            } else if (k.startsWith("MONTH:")) {
                cleanKey.set(k.substring(6));
                mos.write("month", cleanKey, result);
            } else if (k.startsWith("HOUR:")) {
                cleanKey.set(k.substring(5));
                mos.write("hour", cleanKey, result);
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            mos.close();
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "log parser");
        job.setJarByClass(LogParser.class);
        job.setMapperClass(LogMapper.class);
        job.setReducerClass(LogReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        MultipleOutputs.addNamedOutput(job, "filtered", TextOutputFormat.class, Text.class, Text.class);
        MultipleOutputs.addNamedOutput(job, "url", TextOutputFormat.class, Text.class, IntWritable.class);
        MultipleOutputs.addNamedOutput(job, "month", TextOutputFormat.class, Text.class, IntWritable.class);
        MultipleOutputs.addNamedOutput(job, "hour", TextOutputFormat.class, Text.class, IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}

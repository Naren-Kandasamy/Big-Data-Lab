import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ProductPerformance {

    public static class ProductMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private Map<String, String> goodsMap = new HashMap<>();
        private Text outKey = new Text();
        private IntWritable qtyWritable = new IntWritable();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null && cacheFiles.length > 0) {
                FileSystem fs = FileSystem.get(context.getConfiguration());
                Path goodsPath = new Path(cacheFiles[0].getPath());
                try (FSDataInputStream in = fs.open(goodsPath);
                     BufferedReader reader = new BufferedReader(new InputStreamReader(in))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (line.trim().isEmpty() || line.startsWith("product_id")) continue;
                        String[] parts = line.split(",");
                        if (parts.length >= 2) {
                            goodsMap.put(parts[0].trim(), parts[1].trim());
                        }
                    }
                }
            }
        }

        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("receipt_id")) return;
            String[] parts = line.split(",");
            if (parts.length >= 3) {
                String productId = parts[1].trim();
                String productName = goodsMap.getOrDefault(productId, "Unknown");
                try {
                    int qty = Integer.parseInt(parts[2].trim());
                    outKey.set(productId + "," + productName);
                    qtyWritable.set(qty);
                    context.write(outKey, qtyWritable);
                } catch (NumberFormatException e) {
                    // skip malformed quantity
                }
            }
        }
    }

    public static class ProductReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private IntWritable result = new IntWritable();

        public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
            int total = 0;
            for (IntWritable val : values) {
                total += val.get();
            }
            result.set(total);
            context.write(key, result);
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("mapreduce.output.textoutputformat.separator", ",");
        Job job = Job.getInstance(conf, "product performance analysis");
        job.setJarByClass(ProductPerformance.class);
        job.setMapperClass(ProductMapper.class);
        job.setCombinerClass(ProductReducer.class);
        job.setReducerClass(ProductReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        job.addCacheFile(new URI(args[0]));
        FileInputFormat.addInputPath(job, new Path(args[1]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}

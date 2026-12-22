import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class CustomerSpending {

    public static class CustomerMapper extends Mapper<LongWritable, Text, Text, Text> {
        private Text outKey = new Text();
        private Text outVal = new Text();

        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("customer_id")) return;
            String[] parts = line.split(",");
            if (parts.length >= 2) {
                outKey.set(parts[0].trim());
                outVal.set("CUST:" + parts[1].trim());
                context.write(outKey, outVal);
            }
        }
    }

    public static class ReceiptMapper extends Mapper<LongWritable, Text, Text, Text> {
        private Text outKey = new Text();
        private Text outVal = new Text();

        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("receipt_id")) return;
            String[] parts = line.split(",");
            if (parts.length >= 4) {
                try {
                    double amt = Double.parseDouble(parts[3].trim());
                    outKey.set(parts[1].trim());
                    outVal.set("AMT:" + amt);
                    context.write(outKey, outVal);
                } catch (NumberFormatException e) {
                    // skip malformed amount
                }
            }
        }
    }

    public static class SpendingReducer extends Reducer<Text, Text, Text, Text> {
        private Text result = new Text();

        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            boolean isValidCustomer = false;
            double totalSpent = 0.0;

            for (Text val : values) {
                String v = val.toString();
                if (v.startsWith("CUST:")) {
                    isValidCustomer = true;
                } else if (v.startsWith("AMT:")) {
                    totalSpent += Double.parseDouble(v.substring(4));
                }
            }

            if (isValidCustomer) {
                result.set(String.format("%.2f", totalSpent));
                context.write(key, result);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("mapreduce.output.textoutputformat.separator", ",");
        Job job = Job.getInstance(conf, "customer spending analysis");
        job.setJarByClass(CustomerSpending.class);
        job.setReducerClass(SpendingReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, CustomerMapper.class);
        MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, ReceiptMapper.class);
        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}

package itmo.highload;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class EventJob {

    private enum DataQuality {
        BAD_ROWS
    }

    public static class Totals implements Writable {

        private long count;
        private long cents;

        public Totals() {}

        Totals(long count, long cents) {
            this.count = count;
            this.cents = cents;
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            count = in.readLong();
            cents = in.readLong();
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(count);
            out.writeLong(cents);
        }

        @Override
        public String toString() {
            return count + "\t" + BigDecimal.valueOf(cents, 2).toPlainString();
        }

    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, Totals> {

        private final Set<String> types = new HashSet<>(Arrays.asList("view", "click", "add_to_cart", "purchase", "refund"));

        @Override
        public void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            String[] fields = line.toString().split(",", -1);
            try {
                if (fields.length != 5 || !types.contains(fields[2]) ||
                        Long.parseLong(fields[0]) <= 0 || Long.parseLong(fields[1]) <= 0) {
                    context.getCounter(DataQuality.BAD_ROWS).increment(1);
                    return;
                }
                LocalDateTime.parse(fields[3]);
                long cents = new BigDecimal(fields[4]).movePointRight(2).longValueExact();
                context.write(new Text(fields[2]), new Totals(1, cents));
            } catch (NumberFormatException | ArithmeticException | DateTimeParseException e) {
                context.getCounter(DataQuality.BAD_ROWS).increment(1);
            }
        }

    }

    public static class Sum extends Reducer<Text, Totals, Text, Totals> {

        @Override
        public void reduce(Text type, Iterable<Totals> values, Context context) throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (Totals value : values) {
                count += value.count;
                cents += value.cents;
            }
            context.write(type, new Totals(count, cents));
        }

    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || (!"plain".equals(args[2]) && !"combiner".equals(args[2]))) {
            throw new IllegalArgumentException("Expected: input output plain|combiner");
        }
        Configuration config = new Configuration();
        config.set("mapreduce.framework.name", "local");
        Job job = Job.getInstance(config, "shop-events-" + args[2]);
        job.setJarByClass(EventJob.class);
        job.setMapperClass(EventMapper.class);
        if ("combiner".equals(args[2])) {
            job.setCombinerClass(Sum.class);
        }
        job.setReducerClass(Sum.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Totals.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        if (!job.waitForCompletion(true)) {
            System.exit(1);
        }
        for (TaskCounter c : Arrays.asList(TaskCounter.MAP_OUTPUT_RECORDS, TaskCounter.REDUCE_INPUT_RECORDS)) {
            System.out.println(c.name() + "\t" + job.getCounters().findCounter(c).getValue());
        }
        System.out.println("BAD_ROWS\t" + job.getCounters().findCounter(DataQuality.BAD_ROWS).getValue());
    }

}

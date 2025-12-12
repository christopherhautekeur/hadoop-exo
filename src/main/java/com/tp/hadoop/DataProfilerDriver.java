package com.tp.hadoop;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


public class DataProfilerDriver {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: DataProfilerDriver <input> <output>");
            System.exit(-1);
        }


        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Data Profiler");
        job.setJarByClass(DataProfilerDriver.class);


        job.setMapperClass(DataProfilerMapper.class);
        job.setReducerClass(DataProfilerReducer.class);


        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StatsWritable.class);


        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);


        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));


        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
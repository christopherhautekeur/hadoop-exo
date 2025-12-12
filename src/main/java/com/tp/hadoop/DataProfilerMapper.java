package com.tp.hadoop;

import java.io.IOException;


import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;


public class DataProfilerMapper extends Mapper<LongWritable, Text, Text, StatsWritable> {
    private final static Text OUT_KEY = new Text("stats");


    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();


        // toujours compter la ligne
        long total = 1L;
        long valid = 0L;
        long fieldCountSum = 0L;
        double amountSum = 0.0;


        if (line == null || line.trim().isEmpty()) {
            // ligne vide -> emit counts only
            context.write(OUT_KEY, new StatsWritable(total, valid, fieldCountSum, amountSum));
            return;
        }

        String[] parts = line.split(",", -1); // -1 to keep trailing empties


        if (parts.length >= 4) {
            String amountStr = parts[1].trim();
            try {
                double amt = Double.parseDouble(amountStr);
                valid = 1L;
                fieldCountSum = parts.length;
                amountSum = amt;
            } catch (NumberFormatException e) {
            }
        } else {
        }


        context.write(OUT_KEY, new StatsWritable(total, valid, fieldCountSum, amountSum));
    }
}
